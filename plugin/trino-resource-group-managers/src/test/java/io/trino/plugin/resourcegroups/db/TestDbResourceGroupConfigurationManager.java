/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.resourcegroups.db;

import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.trino.execution.resourcegroups.InternalResourceGroup;
import io.trino.plugin.resourcegroups.ResourceGroupIdTemplate;
import io.trino.plugin.resourcegroups.ResourceGroupSelector;
import io.trino.plugin.resourcegroups.ResourceGroupSpec;
import io.trino.plugin.resourcegroups.StaticSelector;
import io.trino.spi.TrinoException;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.spi.resourcegroups.SchedulingPolicy;
import io.trino.spi.resourcegroups.SelectionContext;
import io.trino.spi.resourcegroups.SelectionCriteria;
import io.trino.spi.session.ResourceEstimates;
import org.h2.jdbc.JdbcException;
import org.jdbi.v3.core.statement.UnableToExecuteStatementException;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.spi.resourcegroups.ResourceGroup.DEFAULT_SCHEDULING_WEIGHT;
import static io.trino.spi.resourcegroups.SchedulingPolicy.FAIR;
import static io.trino.spi.resourcegroups.SchedulingPolicy.QUERY_PRIORITY;
import static io.trino.spi.resourcegroups.SchedulingPolicy.WEIGHTED;
import static io.trino.spi.resourcegroups.SchedulingPolicy.WEIGHTED_FAIR;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDbResourceGroupConfigurationManager
{
    private static final String ENVIRONMENT = "test";
    private static final ResourceEstimates EMPTY_RESOURCE_ESTIMATES = new ResourceEstimates(Optional.empty(), Optional.empty(), Optional.empty());
    private static final String QUERY = "SELECT * FROM tableX";

    static H2DaoProvider setup(String prefix)
    {
        DbResourceGroupConfig config = new DbResourceGroupConfig().setConfigDbUrl("jdbc:h2:mem:test_" + prefix + System.nanoTime() + ThreadLocalRandom.current().nextLong() + ";NON_KEYWORDS=KEY,VALUE");
        return new H2DaoProvider(config);
    }

    @Test
    public void testEnvironments()
    {
        H2DaoProvider daoProvider = setup("test_configuration");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        String prodEnvironment = "prod";
        String devEnvironment = "dev";
        dao.insertResourceGroupsGlobalProperties("cpu_quota_period", "1h");
        dao.insertResourceGroupsGlobalProperties("physical_data_scan_quota_period", "1h");
        // two resource groups are the same except the group for the prod environment has a larger softMemoryLimit
        dao.insertResourceGroup(1, "prod_global", "10MB", 1000, 100, 100, "weighted", null, true, "1h", "1d", "5MB", null, prodEnvironment);
        dao.insertResourceGroup(2, "dev_global", "1MB", 1000, 100, 100, "weighted", null, true, "1h", "1d", "5MB", null, devEnvironment);
        dao.insertSelector(1, 1, ".*prod_user.*", null, null, null, null, null, null, null, null);
        dao.insertSelector(2, 2, ".*dev_user.*", null, null, null, null, null, null, null, null);

        // check the prod configuration
        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), prodEnvironment);
        List<ResourceGroupSpec> groups = manager.getRootGroups();
        assertThat(groups).hasSize(1);
        InternalResourceGroup prodGlobal = new InternalResourceGroup("prod_global", (_, _) -> {}, directExecutor());
        manager.configure(prodGlobal, new SelectionContext<>(prodGlobal.getId(), new ResourceGroupIdTemplate("prod_global")));
        assertEqualsResourceGroup(prodGlobal, "10MB", 1000, 100, 100, WEIGHTED, DEFAULT_SCHEDULING_WEIGHT, true, Duration.ofHours(1), Duration.ofDays(1), "5MB");
        assertThat(manager.getSelectors()).hasSize(1);
        ResourceGroupSelector prodSelector = manager.getSelectors().get(0);
        ResourceGroupId prodResourceGroupId = prodSelector.match(new SelectionCriteria(true, "prod_user", ImmutableSet.of(), "prod_user", Optional.empty(), Optional.empty(), ImmutableSet.of(), EMPTY_RESOURCE_ESTIMATES, QUERY, Optional.empty())).get().getResourceGroupId();
        assertThat(prodResourceGroupId.toString()).isEqualTo("prod_global");

        // check the dev configuration
        manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), devEnvironment);
        assertThat(groups).hasSize(1);
        InternalResourceGroup devGlobal = new InternalResourceGroup("dev_global", (_, _) -> {}, directExecutor());
        manager.configure(devGlobal, new SelectionContext<>(prodGlobal.getId(), new ResourceGroupIdTemplate("dev_global")));
        assertEqualsResourceGroup(devGlobal, "1MB", 1000, 100, 100, WEIGHTED, DEFAULT_SCHEDULING_WEIGHT, true, Duration.ofHours(1), Duration.ofDays(1), "5MB");
        assertThat(manager.getSelectors()).hasSize(1);
        ResourceGroupSelector devSelector = manager.getSelectors().get(0);
        ResourceGroupId devResourceGroupId = devSelector.match(new SelectionCriteria(true, "dev_user", ImmutableSet.of(), "dev_user", Optional.empty(), Optional.empty(), ImmutableSet.of(), EMPTY_RESOURCE_ESTIMATES, QUERY, Optional.empty())).get().getResourceGroupId();
        assertThat(devResourceGroupId.toString()).isEqualTo("dev_global");
    }

    @Test
    public void testConfiguration()
    {
        H2DaoProvider daoProvider = setup("test_configuration");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroupsGlobalProperties("cpu_quota_period", "1h");
        dao.insertResourceGroupsGlobalProperties("physical_data_scan_quota_period", "1h");
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "weighted", null, true, "1h", "1d", "1TB", null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "2MB", 4, 3, 3, null, 5, null, null, null, "10GB", 1L, ENVIRONMENT);
        dao.insertSelector(2, 1, null, null, null, null, null, null, null, null, null);
        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        assertEqualsResourceGroup(global, "1MB", 1000, 100, 100, WEIGHTED, DEFAULT_SCHEDULING_WEIGHT, true, Duration.ofHours(1), Duration.ofDays(1), "1TB");
        InternalResourceGroup sub = global.getOrCreateSubGroup("sub");
        manager.configure(sub, new SelectionContext<>(sub.getId(), new ResourceGroupIdTemplate("global.sub")));
        assertEqualsResourceGroup(sub, "2MB", 4, 3, 3, FAIR, 5, false, Duration.ofMillis(Long.MAX_VALUE), Duration.ofMillis(Long.MAX_VALUE), "10GB");
    }

    @Test
    public void testDuplicateRoots()
    {
        H2DaoProvider daoProvider = setup("test_dup_roots");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        assertThatThrownBy(() -> dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT))
                .isInstanceOfSatisfying(UnableToExecuteStatementException.class, ex -> {
                    assertThat(ex.getCause()).isInstanceOf(JdbcException.class);
                    assertThat(ex.getCause().getMessage()).startsWith("Unique index or primary key violation");
                });
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);
    }

    @Test
    public void testDuplicateGroups()
    {
        H2DaoProvider daoProvider = setup("test_dup_subs");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "1MB", 1000, 100, 100, null, null, null, null, null, null, 1L, ENVIRONMENT);
        assertThatThrownBy(() -> dao.insertResourceGroup(2, "sub", "1MB", 1000, 100, 100, null, null, null, null, null, null, 1L, ENVIRONMENT))
                .isInstanceOfSatisfying(UnableToExecuteStatementException.class, ex -> {
                    assertThat(ex.getCause()).isInstanceOf(JdbcException.class);
                    assertThat(ex.getCause().getMessage()).startsWith("Unique index or primary key violation");
                });
        dao.insertSelector(2, 2, null, null, null, null, null, null, null, null, null);
    }

    @Test
    public void testMissing()
    {
        H2DaoProvider daoProvider = setup("test_missing");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "weighted", null, true, "1h", "1d", null, null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "2MB", 4, 3, 3, null, 5, null, null, null, null, 1L, ENVIRONMENT);
        dao.insertResourceGroupsGlobalProperties("cpu_quota_period", "1h");
        dao.insertSelector(2, 1, null, null, null, null, null, null, null, null, null);
        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup missing = new InternalResourceGroup("missing", (_, _) -> {}, directExecutor());

        assertThatThrownBy(() -> manager.configure(missing, new SelectionContext<>(missing.getId(), new ResourceGroupIdTemplate("missing"))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("No matching configuration found for [missing] using [missing]");
    }

    @Test
    @Timeout(60)
    public void testReconfig()
            throws Exception
    {
        H2DaoProvider daoProvider = setup("test_reconfig");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "weighted", null, true, "1h", "1d", "1GB", null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "2MB", 4, 3, 3, null, 5, null, null, null, "100MB", 1L, ENVIRONMENT);
        dao.insertSelector(2, 1, null, null, null, null, null, null, null, null, null);
        dao.insertResourceGroupsGlobalProperties("cpu_quota_period", "1h");
        dao.insertResourceGroupsGlobalProperties("physical_data_scan_quota_period", "1h");
        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        manager.start();
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        InternalResourceGroup globalSub = global.getOrCreateSubGroup("sub");
        manager.configure(globalSub, new SelectionContext<>(globalSub.getId(), new ResourceGroupIdTemplate("global.sub")));
        // Verify record exists
        assertEqualsResourceGroup(globalSub, "2MB", 4, 3, 3, FAIR, 5, false, Duration.ofMillis(Long.MAX_VALUE), Duration.ofMillis(Long.MAX_VALUE), "100MB");
        dao.updateResourceGroup(2, "sub", "3MB", 2, 1, 1, "weighted", 6, true, "1h", "1d", "10MB", 1L, ENVIRONMENT);
        do {
            MILLISECONDS.sleep(500);
        }
        while (globalSub.getJmxExport() == false);
        // Verify update
        assertEqualsResourceGroup(globalSub, "3MB", 2, 1, 1, WEIGHTED, 6, true, Duration.ofHours(1), Duration.ofDays(1), "10MB");
        // Verify delete
        dao.deleteSelectors(2);
        dao.deleteResourceGroup(2);
        do {
            MILLISECONDS.sleep(500);
        }
        while (!globalSub.isDisabled());
    }

    @Test
    public void testReconfiguringSchedulingDefaults()
    {
        H2DaoProvider daoProvider = setup("test_scheduling_defaults_reconfig");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "weighted", 6, null, null, null, null, null, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        assertThat(global.getSchedulingPolicy()).isEqualTo(WEIGHTED);
        assertThat(global.getSchedulingWeight()).isEqualTo(6);

        dao.updateResourceGroup(1, "global", "1MB", 1000, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(global.getSchedulingWeight()).isEqualTo(DEFAULT_SCHEDULING_WEIGHT);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("schedulingPolicyAndWeightReconfigurationScenarios")
    public void testSchedulingPolicyAndWeightAreReconfiguredIndependently(SchedulingPolicyAndWeightReconfigurationScenario scenario)
    {
        H2DaoProvider daoProvider = setup(scenario.databaseName());
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, scenario.initialPolicy(), scenario.initialWeight(), null, null, null, null, null, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        assertThat(global.getSchedulingPolicy()).isEqualTo(scenario.initialRuntimePolicy());
        assertThat(global.getSchedulingWeight()).isEqualTo(scenario.initialRuntimeWeight());

        dao.updateResourceGroup(1, "global", "1MB", 1000, 100, 100, scenario.updatedPolicy(), scenario.updatedWeight(), null, null, null, null, null, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(scenario.expectedPolicy());
        assertThat(global.getSchedulingWeight()).isEqualTo(scenario.expectedWeight());
    }

    private static Stream<SchedulingPolicyAndWeightReconfigurationScenario> schedulingPolicyAndWeightReconfigurationScenarios()
    {
        return Stream.of(
                reconfiguration("policy_removed_weight_retained", "weighted", 6, null, 6, WEIGHTED, 6, FAIR, 6),
                reconfiguration("policy_retained_weight_removed", "weighted", 6, "weighted", null, WEIGHTED, 6, WEIGHTED, DEFAULT_SCHEDULING_WEIGHT),
                reconfiguration("policy_and_weight_removed", "weighted", 6, null, null, WEIGHTED, 6, FAIR, DEFAULT_SCHEDULING_WEIGHT),
                reconfiguration("fair_policy_weight_removed", "fair", 6, "fair", null, FAIR, 6, FAIR, DEFAULT_SCHEDULING_WEIGHT),
                reconfiguration("weighted_fair_policy_removed", "weighted_fair", 6, null, 6, WEIGHTED_FAIR, 6, FAIR, 6),
                reconfiguration("weighted_fair_policy_weight_removed", "weighted_fair", 6, "weighted_fair", null, WEIGHTED_FAIR, 6, WEIGHTED_FAIR, DEFAULT_SCHEDULING_WEIGHT),
                reconfiguration("query_priority_policy_removed_weight_retained", "query_priority", 6, null, 6, QUERY_PRIORITY, 6, FAIR, 6),
                reconfiguration("policy_absent_weight_removed", null, 6, null, null, FAIR, 6, FAIR, DEFAULT_SCHEDULING_WEIGHT),
                reconfiguration("policy_present_weight_absent", "weighted", null, "weighted", null, WEIGHTED, DEFAULT_SCHEDULING_WEIGHT, WEIGHTED, DEFAULT_SCHEDULING_WEIGHT),
                reconfiguration("defaults_added", null, null, "weighted", 6, FAIR, DEFAULT_SCHEDULING_WEIGHT, WEIGHTED, 6));
    }

    private static SchedulingPolicyAndWeightReconfigurationScenario reconfiguration(
            String databaseName,
            String initialPolicy,
            Integer initialWeight,
            String updatedPolicy,
            Integer updatedWeight,
            SchedulingPolicy initialRuntimePolicy,
            int initialRuntimeWeight,
            SchedulingPolicy expectedPolicy,
            int expectedWeight)
    {
        return new SchedulingPolicyAndWeightReconfigurationScenario(
                databaseName,
                initialPolicy,
                initialWeight,
                updatedPolicy,
                updatedWeight,
                initialRuntimePolicy,
                initialRuntimeWeight,
                expectedPolicy,
                expectedWeight);
    }

    private record SchedulingPolicyAndWeightReconfigurationScenario(
            String databaseName,
            String initialPolicy,
            Integer initialWeight,
            String updatedPolicy,
            Integer updatedWeight,
            SchedulingPolicy initialRuntimePolicy,
            int initialRuntimeWeight,
            SchedulingPolicy expectedPolicy,
            int expectedWeight)
    {
        @Override
        public String toString()
        {
            return databaseName;
        }
    }

    @Test
    public void testReconfiguringSubGroupSchedulingDefaultsIndependently()
    {
        H2DaoProvider daoProvider = setup("test_sub_group_scheduling_defaults");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "weighted_fair", null, null, null, null, null, null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "1MB", 1000, 100, 100, "weighted_fair", 6, null, null, null, null, 1L, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        InternalResourceGroup sub = global.getOrCreateSubGroup("sub");
        manager.configure(sub, new SelectionContext<>(sub.getId(), new ResourceGroupIdTemplate("global.sub")));
        assertThat(global.getSchedulingPolicy()).isEqualTo(WEIGHTED_FAIR);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(WEIGHTED_FAIR);
        assertThat(sub.getSchedulingWeight()).isEqualTo(6);

        // Removing only the policy restores the non-root default without changing the weight.
        dao.updateResourceGroup(2, "sub", "1MB", 1000, 100, 100, null, 6, null, null, null, null, 1L, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(WEIGHTED_FAIR);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(sub.getSchedulingWeight()).isEqualTo(6);

        // Removing only the weight preserves the explicit policy and restores weight 1.
        dao.updateResourceGroup(2, "sub", "1MB", 1000, 100, 100, "weighted_fair", null, null, null, null, null, 1L, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(WEIGHTED_FAIR);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(WEIGHTED_FAIR);
        assertThat(sub.getSchedulingWeight()).isEqualTo(DEFAULT_SCHEDULING_WEIGHT);

        // Removing both values restores both defaults.
        dao.updateResourceGroup(2, "sub", "1MB", 1000, 100, 100, null, null, null, null, null, null, 1L, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(WEIGHTED_FAIR);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(sub.getSchedulingWeight()).isEqualTo(DEFAULT_SCHEDULING_WEIGHT);
    }

    @Test
    public void testReconfiguringQueryPrioritySchedulingDefaults()
    {
        H2DaoProvider daoProvider = setup("test_query_priority_scheduling_defaults_reconfig");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "1MB", 1000, 100, 100, null, null, null, null, null, null, 1L, ENVIRONMENT);
        dao.insertResourceGroup(3, "leaf", "1MB", 1000, 100, 100, null, null, null, null, null, null, 2L, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        InternalResourceGroup sub = global.getOrCreateSubGroup("sub");
        manager.configure(sub, new SelectionContext<>(sub.getId(), new ResourceGroupIdTemplate("global.sub")));
        InternalResourceGroup leaf = sub.getOrCreateSubGroup("leaf");
        manager.configure(leaf, new SelectionContext<>(leaf.getId(), new ResourceGroupIdTemplate("global.sub.leaf")));

        assertThat(global.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);

        dao.updateResourceGroup(1, "global", "1MB", 1000, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(FAIR);
    }

    @Test
    public void testReconfiguringQueryPriorityDoesNotResetExplicitChildren()
    {
        H2DaoProvider daoProvider = setup("test_query_priority_explicit_child_reconfig");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, 1L, ENVIRONMENT);
        dao.insertResourceGroup(3, "leaf", "1MB", 1000, 100, 100, null, null, null, null, null, null, 2L, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        InternalResourceGroup sub = global.getOrCreateSubGroup("sub");
        manager.configure(sub, new SelectionContext<>(sub.getId(), new ResourceGroupIdTemplate("global.sub")));
        InternalResourceGroup leaf = sub.getOrCreateSubGroup("leaf");
        manager.configure(leaf, new SelectionContext<>(leaf.getId(), new ResourceGroupIdTemplate("global.sub.leaf")));

        assertThat(global.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);

        dao.updateResourceGroup(1, "global", "1MB", 1000, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
    }

    @Test
    public void testFailedPolicyReloadDoesNotPublishNewSelectors()
    {
        H2DaoProvider daoProvider = setup("test_failed_policy_reload");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        insertTransitionGroup(dao, 1, "parent", "fair", null);
        insertTransitionGroup(dao, 2, "child", "fair", 1L);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup parent = new InternalResourceGroup("parent", (_, _) -> {}, directExecutor());
        manager.configure(parent, new SelectionContext<>(parent.getId(), new ResourceGroupIdTemplate("parent")));
        InternalResourceGroup child = parent.getOrCreateSubGroup("child");
        manager.configure(child, new SelectionContext<>(child.getId(), new ResourceGroupIdTemplate("parent.child")));

        dao.updateResourceGroup(1, "parent", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, null, ENVIRONMENT);
        dao.updateSelector(1, "changed", null, null, null, null, null, null, null, null, null, null, null, null, null);
        manager.load();

        assertThat(parent.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(child.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(((StaticSelector) manager.getSelectors().get(0)).getUserRegex()).isEmpty();
    }

    @Test
    public void testFailedSchedulingReloadRestoresRuntimeConfiguration()
    {
        H2DaoProvider daoProvider = setup("test_failed_scheduling_reload");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "fair", 6, null, null, null, null, null, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        assertThat(global.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(global.getSchedulingWeight()).isEqualTo(6);

        // The policy update is valid, but the weight is invalid. The failed reload must not leave
        // the policy change applied, and the old spec must remain eligible for a later retry.
        dao.updateResourceGroup(1, "global", "1MB", 1000, 100, 100, "weighted", 0, null, null, null, null, null, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(global.getSchedulingWeight()).isEqualTo(6);

        dao.updateResourceGroup(1, "global", "1MB", 1000, 100, 100, "weighted", 1, null, null, null, null, null, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(WEIGHTED);
        assertThat(global.getSchedulingWeight()).isEqualTo(DEFAULT_SCHEDULING_WEIGHT);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("inheritedQueryPriorityReconfigurationScenarios")
    public void testReconfiguringParentQueryPriorityForNestedGroups(InheritedQueryPriorityReconfigurationScenario scenario)
    {
        H2DaoProvider daoProvider = setup(scenario.databaseName());
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "1MB", 1000, 100, 100, scenario.childPolicy(), null, null, null, null, null, 1L, ENVIRONMENT);
        dao.insertResourceGroup(3, "leaf", "1MB", 1000, 100, 100, null, null, null, null, null, null, 2L, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        InternalResourceGroup sub = global.getOrCreateSubGroup("sub");
        manager.configure(sub, new SelectionContext<>(sub.getId(), new ResourceGroupIdTemplate("global.sub")));
        InternalResourceGroup leaf = sub.getOrCreateSubGroup("leaf");
        manager.configure(leaf, new SelectionContext<>(leaf.getId(), new ResourceGroupIdTemplate("global.sub.leaf")));

        assertThat(global.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);

        dao.updateResourceGroup(1, "global", "1MB", 1000, 100, 100, scenario.updatedParentPolicy(), null, null, null, null, null, null, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(scenario.expectedParentPolicy());
        assertThat(sub.getSchedulingPolicy()).isEqualTo(scenario.expectedChildPolicy());
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(scenario.expectedGrandchildPolicy());
    }

    private static Stream<InheritedQueryPriorityReconfigurationScenario> inheritedQueryPriorityReconfigurationScenarios()
    {
        return Stream.of(
                inheritedScenario("inherited_chain_fair", null, null, FAIR, FAIR, FAIR),
                inheritedScenario("inherited_chain_weighted", "weighted", null, WEIGHTED, FAIR, FAIR),
                inheritedScenario("inherited_chain_weighted_fair", "weighted_fair", null, WEIGHTED_FAIR, FAIR, FAIR),
                inheritedScenario("explicit_child_chain_fair", "fair", "query_priority", FAIR, QUERY_PRIORITY, QUERY_PRIORITY),
                inheritedScenario("explicit_child_chain_weighted", "weighted", "query_priority", WEIGHTED, QUERY_PRIORITY, QUERY_PRIORITY),
                inheritedScenario("explicit_child_chain_weighted_fair", "weighted_fair", "query_priority", WEIGHTED_FAIR, QUERY_PRIORITY, QUERY_PRIORITY),
                inheritedScenario("explicit_child_chain_null", null, "query_priority", FAIR, QUERY_PRIORITY, QUERY_PRIORITY));
    }

    private static InheritedQueryPriorityReconfigurationScenario inheritedScenario(
            String databaseName,
            String updatedParentPolicy,
            String childPolicy,
            SchedulingPolicy expectedParentPolicy,
            SchedulingPolicy expectedChildPolicy,
            SchedulingPolicy expectedGrandchildPolicy)
    {
        return new InheritedQueryPriorityReconfigurationScenario(
                databaseName,
                updatedParentPolicy,
                childPolicy,
                expectedParentPolicy,
                expectedChildPolicy,
                expectedGrandchildPolicy);
    }

    private record InheritedQueryPriorityReconfigurationScenario(
            String databaseName,
            String updatedParentPolicy,
            String childPolicy,
            SchedulingPolicy expectedParentPolicy,
            SchedulingPolicy expectedChildPolicy,
            SchedulingPolicy expectedGrandchildPolicy)
    {
        @Override
        public String toString()
        {
            return databaseName;
        }
    }

    @Test
    public void testRemovingExplicitQueryPriorityPolicyRestoresDefault()
    {
        H2DaoProvider daoProvider = setup("test_explicit_query_priority_removal");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "weighted", null, null, null, null, null, null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, 1L, ENVIRONMENT);
        dao.insertResourceGroup(3, "leaf", "1MB", 1000, 100, 100, null, null, null, null, null, null, 2L, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        InternalResourceGroup sub = global.getOrCreateSubGroup("sub");
        manager.configure(sub, new SelectionContext<>(sub.getId(), new ResourceGroupIdTemplate("global.sub")));
        InternalResourceGroup leaf = sub.getOrCreateSubGroup("leaf");
        manager.configure(leaf, new SelectionContext<>(leaf.getId(), new ResourceGroupIdTemplate("global.sub.leaf")));

        assertThat(global.getSchedulingPolicy()).isEqualTo(WEIGHTED);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);

        dao.updateResourceGroup(2, "sub", "1MB", 1000, 100, 100, null, null, null, null, null, null, 1L, ENVIRONMENT);
        manager.load();

        assertThat(global.getSchedulingPolicy()).isEqualTo(WEIGHTED);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(FAIR);
    }

    @Test
    public void testRemovingExplicitQueryPriorityPolicyRestoresInheritance()
    {
        H2DaoProvider daoProvider = setup("test_explicit_query_priority_inheritance_removal");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, 1L, ENVIRONMENT);
        dao.insertResourceGroup(3, "leaf", "1MB", 1000, 100, 100, null, null, null, null, null, null, 2L, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup global = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());
        manager.configure(global, new SelectionContext<>(global.getId(), new ResourceGroupIdTemplate("global")));
        InternalResourceGroup sub = global.getOrCreateSubGroup("sub");
        manager.configure(sub, new SelectionContext<>(sub.getId(), new ResourceGroupIdTemplate("global.sub")));
        InternalResourceGroup leaf = sub.getOrCreateSubGroup("leaf");
        manager.configure(leaf, new SelectionContext<>(leaf.getId(), new ResourceGroupIdTemplate("global.sub.leaf")));

        dao.updateResourceGroup(2, "sub", "1MB", 1000, 100, 100, null, null, null, null, null, null, 1L, ENVIRONMENT);
        manager.load();
        assertThat(global.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);

        dao.updateResourceGroup(1, "global", "1MB", 1000, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        manager.load();
        assertThat(global.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(sub.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(leaf.getSchedulingPolicy()).isEqualTo(FAIR);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databaseParentChildPolicyTransitionScenarios")
    public void testDatabaseParentChildPolicyTransitionScenarios(DatabaseParentChildPolicyTransitionScenario scenario)
    {
        H2DaoProvider daoProvider = setup(scenario.databaseName());
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        insertTransitionGroup(dao, 1, "parent", scenario.originalParentPolicy(), null);
        insertTransitionGroup(dao, 2, "child", scenario.originalChildPolicy(), 1L);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup parent = new InternalResourceGroup("parent", (_, _) -> {}, directExecutor());
        manager.configure(parent, new SelectionContext<>(parent.getId(), new ResourceGroupIdTemplate("parent")));
        InternalResourceGroup child = parent.getOrCreateSubGroup("child");

        if (!scenario.valid()) {
            child.setMaxQueuedQueries(7);
            child.setHardConcurrencyLimit(3);
            child.setSchedulingWeight(9);
            assertThatThrownBy(() -> manager.configure(child, new SelectionContext<>(child.getId(), new ResourceGroupIdTemplate("parent.child"))))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Parent of");
            assertThat(child.getMaxQueuedQueries()).isEqualTo(7);
            assertThat(child.getHardConcurrencyLimit()).isEqualTo(3);
            assertThat(child.getSchedulingWeight()).isEqualTo(9);
            return;
        }

        manager.configure(child, new SelectionContext<>(child.getId(), new ResourceGroupIdTemplate("parent.child")));
        assertThat(parent.getSchedulingPolicy()).isEqualTo(scenario.expectedParentPolicyBeforeChange());
        assertThat(child.getSchedulingPolicy()).isEqualTo(scenario.expectedChildPolicyBeforeChange());
        assertThat(parent.getSchedulingWeight()).isEqualTo(DEFAULT_SCHEDULING_WEIGHT);
        assertThat(child.getSchedulingWeight()).isEqualTo(DEFAULT_SCHEDULING_WEIGHT);

        switch (scenario.change()) {
            case PARENT -> updateTransitionGroup(dao, 1, "parent", null, null);
            case CHILD -> updateTransitionGroup(dao, 2, "child", null, 1L);
            case NONE -> { }
        }
        manager.load();

        assertThat(parent.getSchedulingPolicy()).isEqualTo(scenario.expectedParentPolicyAfterChange());
        assertThat(child.getSchedulingPolicy()).isEqualTo(scenario.expectedChildPolicyAfterChange());
        assertThat(parent.getSchedulingWeight()).isEqualTo(DEFAULT_SCHEDULING_WEIGHT);
        assertThat(child.getSchedulingWeight()).isEqualTo(DEFAULT_SCHEDULING_WEIGHT);
    }

    @Test
    public void testReloadingParentAndChildToQueryPriorityUsesTargetConfiguration()
    {
        H2DaoProvider daoProvider = setup("test_parent_child_query_priority_reload");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        insertTransitionGroup(dao, 1, "parent", "fair", null);
        insertTransitionGroup(dao, 2, "child", "fair", 1L);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup parent = new InternalResourceGroup("parent", (_, _) -> {}, directExecutor());
        manager.configure(parent, new SelectionContext<>(parent.getId(), new ResourceGroupIdTemplate("parent")));
        InternalResourceGroup child = parent.getOrCreateSubGroup("child");
        manager.configure(child, new SelectionContext<>(child.getId(), new ResourceGroupIdTemplate("parent.child")));

        dao.updateResourceGroup(1, "parent", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, null, ENVIRONMENT);
        dao.updateResourceGroup(2, "child", "1MB", 1000, 100, 100, null, null, null, null, null, null, 1L, ENVIRONMENT);
        manager.load();

        assertThat(parent.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(child.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
    }

    @Test
    public void testReloadingParentAndExplicitChildToQueryPriorityUsesTargetConfiguration()
    {
        H2DaoProvider daoProvider = setup("test_parent_explicit_child_query_priority_reload");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        insertTransitionGroup(dao, 1, "parent", "fair", null);
        insertTransitionGroup(dao, 2, "child", "fair", 1L);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup parent = new InternalResourceGroup("parent", (_, _) -> {}, directExecutor());
        manager.configure(parent, new SelectionContext<>(parent.getId(), new ResourceGroupIdTemplate("parent")));
        InternalResourceGroup child = parent.getOrCreateSubGroup("child");
        manager.configure(child, new SelectionContext<>(child.getId(), new ResourceGroupIdTemplate("parent.child")));

        // Both records change in one reload. The explicit child must be configured before the
        // parent validates the target QUERY_PRIORITY hierarchy.
        dao.updateResourceGroup(1, "parent", "1MB", 1000, 100, 100, "query_priority", null, null, null, null, null, null, ENVIRONMENT);
        dao.updateResourceGroup(2, "child", "1MB", 999, 100, 100, "query_priority", null, null, null, null, null, 1L, ENVIRONMENT);
        manager.load();

        assertThat(parent.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
        assertThat(child.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
    }

    @Test
    public void testReloadingParentAndChildAwayFromQueryPriorityUsesTargetConfiguration()
    {
        H2DaoProvider daoProvider = setup("test_parent_child_query_priority_removal_reload");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        insertTransitionGroup(dao, 1, "parent", "query_priority", null);
        insertTransitionGroup(dao, 2, "child", "query_priority", 1L);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup parent = new InternalResourceGroup("parent", (_, _) -> {}, directExecutor());
        manager.configure(parent, new SelectionContext<>(parent.getId(), new ResourceGroupIdTemplate("parent")));
        InternalResourceGroup child = parent.getOrCreateSubGroup("child");
        manager.configure(child, new SelectionContext<>(child.getId(), new ResourceGroupIdTemplate("parent.child")));

        dao.updateResourceGroup(1, "parent", "1MB", 1000, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        dao.updateResourceGroup(2, "child", "1MB", 1000, 100, 100, null, null, null, null, null, null, 1L, ENVIRONMENT);
        manager.load();

        assertThat(parent.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(child.getSchedulingPolicy()).isEqualTo(FAIR);
    }

    @Test
    public void testReloadingParentAndExplicitChildAwayFromQueryPriorityPreservesChild()
    {
        H2DaoProvider daoProvider = setup("test_parent_explicit_child_query_priority_removal_reload");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        insertTransitionGroup(dao, 1, "parent", "query_priority", null);
        insertTransitionGroup(dao, 2, "child", "query_priority", 1L);
        dao.insertSelector(1, 1, null, null, null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        InternalResourceGroup parent = new InternalResourceGroup("parent", (_, _) -> {}, directExecutor());
        manager.configure(parent, new SelectionContext<>(parent.getId(), new ResourceGroupIdTemplate("parent")));
        InternalResourceGroup child = parent.getOrCreateSubGroup("child");
        manager.configure(child, new SelectionContext<>(child.getId(), new ResourceGroupIdTemplate("parent.child")));

        // Removing the parent's policy must not reset the explicitly configured child, even when
        // the child record is included in the same reload.
        dao.updateResourceGroup(1, "parent", "1MB", 1000, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        dao.updateResourceGroup(2, "child", "1MB", 999, 100, 100, "query_priority", null, null, null, null, null, 1L, ENVIRONMENT);
        manager.load();

        assertThat(parent.getSchedulingPolicy()).isEqualTo(FAIR);
        assertThat(child.getSchedulingPolicy()).isEqualTo(QUERY_PRIORITY);
    }

    private static Stream<DatabaseParentChildPolicyTransitionScenario> databaseParentChildPolicyTransitionScenarios()
    {
        List<DatabaseParentChildPolicyTransitionScenario> scenarios = new ArrayList<>();
        for (SchedulingPolicy nonPriorityParentPolicy : nonPrioritySchedulingPolicies()) {
            String parentPolicy = nonPriorityParentPolicy.name().toLowerCase(Locale.ENGLISH);
            for (SchedulingPolicy nonPriorityChildPolicy : nonPrioritySchedulingPolicies()) {
                String childPolicy = nonPriorityChildPolicy.name().toLowerCase(Locale.ENGLISH);
                scenarios.add(transition(
                        "nonpriority_" + parentPolicy + "_" + childPolicy + "_parent",
                        "NonPriority/NonPriority; A -> NULL (" + parentPolicy + "/" + childPolicy + ")",
                        parentPolicy,
                        childPolicy,
                        TransitionChange.PARENT,
                        nonPriorityParentPolicy,
                        nonPriorityChildPolicy,
                        FAIR,
                        nonPriorityChildPolicy,
                        true));
            }
            scenarios.add(transition(
                    "nonpriority_" + parentPolicy + "_priority_parent",
                    "NonPriority/Priority; A -> NULL (" + parentPolicy + ")",
                    parentPolicy,
                    "query_priority",
                    TransitionChange.PARENT,
                    nonPriorityParentPolicy,
                    QUERY_PRIORITY,
                    FAIR,
                    QUERY_PRIORITY,
                    true));
            scenarios.add(transition(
                    "nonpriority_" + parentPolicy + "_null_parent",
                    "NonPriority/NULL; A -> NULL (" + parentPolicy + ")",
                    parentPolicy,
                    null,
                    TransitionChange.PARENT,
                    nonPriorityParentPolicy,
                    FAIR,
                    FAIR,
                    FAIR,
                    true));
            scenarios.add(transition(
                    "priority_" + parentPolicy + "_parent_invalid",
                    "Priority/NonPriority; A -> NULL (" + parentPolicy + ")",
                    "query_priority",
                    parentPolicy,
                    TransitionChange.PARENT,
                    null,
                    null,
                    null,
                    null,
                    false));
            for (SchedulingPolicy nonPriorityChildPolicy : nonPrioritySchedulingPolicies()) {
                String childPolicy = nonPriorityChildPolicy.name().toLowerCase(Locale.ENGLISH);
                scenarios.add(transition(
                        "nonpriority_" + parentPolicy + "_" + childPolicy + "_child",
                        "NonPriority/NonPriority; B -> NULL (" + parentPolicy + "/" + childPolicy + ")",
                        parentPolicy,
                        childPolicy,
                        TransitionChange.CHILD,
                        nonPriorityParentPolicy,
                        nonPriorityChildPolicy,
                        nonPriorityParentPolicy,
                        FAIR,
                        true));
            }
            scenarios.add(transition(
                    "nonpriority_" + parentPolicy + "_priority_child",
                    "NonPriority/Priority; B -> NULL (" + parentPolicy + ")",
                    parentPolicy,
                    "query_priority",
                    TransitionChange.CHILD,
                    nonPriorityParentPolicy,
                    QUERY_PRIORITY,
                    nonPriorityParentPolicy,
                    FAIR,
                    true));
            scenarios.add(transition(
                    "nonpriority_" + parentPolicy + "_null_child",
                    "NonPriority/NULL; B remains NULL (" + parentPolicy + ")",
                    parentPolicy,
                    null,
                    TransitionChange.NONE,
                    nonPriorityParentPolicy,
                    FAIR,
                    nonPriorityParentPolicy,
                    FAIR,
                    true));
            scenarios.add(transition(
                    "priority_" + parentPolicy + "_child_invalid",
                    "Priority/NonPriority; B -> NULL (" + parentPolicy + ")",
                    "query_priority",
                    parentPolicy,
                    TransitionChange.CHILD,
                    null,
                    null,
                    null,
                    null,
                    false));
            scenarios.add(transition(
                    "null_" + parentPolicy + "_child",
                    "NULL/NonPriority; B -> NULL (" + parentPolicy + ")",
                    null,
                    parentPolicy,
                    TransitionChange.CHILD,
                    FAIR,
                    nonPriorityParentPolicy,
                    FAIR,
                    FAIR,
                    true));
        }
        scenarios.add(transition("priority_priority_parent", "Priority/Priority; A -> NULL", "query_priority", "query_priority", TransitionChange.PARENT, QUERY_PRIORITY, QUERY_PRIORITY, FAIR, QUERY_PRIORITY, true));
        scenarios.add(transition("priority_null_parent", "Priority/NULL; A -> NULL", "query_priority", null, TransitionChange.PARENT, QUERY_PRIORITY, QUERY_PRIORITY, FAIR, FAIR, true));
        scenarios.add(transition("priority_priority_child", "Priority/Priority; B -> NULL", "query_priority", "query_priority", TransitionChange.CHILD, QUERY_PRIORITY, QUERY_PRIORITY, QUERY_PRIORITY, QUERY_PRIORITY, true));
        scenarios.add(transition("priority_null_child", "Priority/NULL; B remains NULL", "query_priority", null, TransitionChange.NONE, QUERY_PRIORITY, QUERY_PRIORITY, QUERY_PRIORITY, QUERY_PRIORITY, true));
        scenarios.add(transition("null_priority_child", "NULL/Priority; B -> NULL", null, "query_priority", TransitionChange.CHILD, FAIR, QUERY_PRIORITY, FAIR, FAIR, true));
        scenarios.add(transition("null_null_child", "NULL/NULL; B remains NULL", null, null, TransitionChange.NONE, FAIR, FAIR, FAIR, FAIR, true));
        return scenarios.stream();
    }

    private static List<SchedulingPolicy> nonPrioritySchedulingPolicies()
    {
        return List.of(FAIR, WEIGHTED, WEIGHTED_FAIR);
    }

    private static DatabaseParentChildPolicyTransitionScenario transition(
            String databaseName,
            String name,
            String originalParentPolicy,
            String originalChildPolicy,
            TransitionChange change,
            SchedulingPolicy expectedParentPolicyBeforeChange,
            SchedulingPolicy expectedChildPolicyBeforeChange,
            SchedulingPolicy expectedParentPolicyAfterChange,
            SchedulingPolicy expectedChildPolicyAfterChange,
            boolean valid)
    {
        return new DatabaseParentChildPolicyTransitionScenario(
                databaseName,
                name,
                originalParentPolicy,
                originalChildPolicy,
                change,
                expectedParentPolicyBeforeChange,
                expectedChildPolicyBeforeChange,
                expectedParentPolicyAfterChange,
                expectedChildPolicyAfterChange,
                valid);
    }

    private static void insertTransitionGroup(H2ResourceGroupsDao dao, long id, String name, String schedulingPolicy, Long parent)
    {
        dao.insertResourceGroup(id, name, "1MB", 1000, 100, 100, schedulingPolicy, null, null, null, null, null, parent, ENVIRONMENT);
    }

    private static void updateTransitionGroup(H2ResourceGroupsDao dao, long id, String name, String schedulingPolicy, Long parent)
    {
        dao.updateResourceGroup(id, name, "1MB", 1000, 100, 100, schedulingPolicy, null, null, null, null, null, parent, ENVIRONMENT);
    }

    private enum TransitionChange
    {
        PARENT,
        CHILD,
        NONE
    }

    private record DatabaseParentChildPolicyTransitionScenario(
            String databaseName,
            String name,
            String originalParentPolicy,
            String originalChildPolicy,
            TransitionChange change,
            SchedulingPolicy expectedParentPolicyBeforeChange,
            SchedulingPolicy expectedChildPolicyBeforeChange,
            SchedulingPolicy expectedParentPolicyAfterChange,
            SchedulingPolicy expectedChildPolicyAfterChange,
            boolean valid)
    {
        @Override
        public String toString()
        {
            return name;
        }
    }

    @Test
    public void testExactMatchSelector()
    {
        H2DaoProvider daoProvider = setup("test_exact_match_selector");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.createExactMatchSelectorsTable();
        dao.insertResourceGroup(1, "global", "1MB", 1000, 100, 100, "weighted", null, true, "1h", "1d", null, null, ENVIRONMENT);
        dao.insertResourceGroup(2, "sub", "2MB", 4, 3, 3, null, 5, null, null, null, null, 1L, ENVIRONMENT);
        dao.insertSelector(2, 1, null, null, null, null, null, null, null, null, null);
        dao.insertResourceGroupsGlobalProperties("cpu_quota_period", "1h");
        DbResourceGroupConfig config = new DbResourceGroupConfig();
        config.setExactMatchSelectorEnabled(true);
        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, config, daoProvider.get(), ENVIRONMENT);
        manager.load();
        assertThat(manager.getSelectors()).hasSize(2);
        assertThat(manager.getSelectors().get(0)).isInstanceOf(DbSourceExactMatchSelector.class);

        config.setExactMatchSelectorEnabled(false);
        manager = new DbResourceGroupConfigurationManager(_ -> {}, config, daoProvider.get(), ENVIRONMENT);
        manager.load();
        assertThat(manager.getSelectors()).hasSize(1);
        assertThat(manager.getSelectors().get(0) instanceof DbSourceExactMatchSelector).isFalse();
    }

    @Test
    public void testSelectorPriority()
    {
        H2DaoProvider daoProvider = setup("selectors");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "100%", 100, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);

        final int numberOfUsers = 100;
        List<String> expectedUsers = new ArrayList<>();

        int[] randomPriorities = ThreadLocalRandom.current()
                .ints(0, 1000)
                .distinct()
                .limit(numberOfUsers)
                .toArray();

        // insert several selectors with unique random priority where userRegex is equal to the priority
        for (int i = 0; i < numberOfUsers; i++) {
            int priority = randomPriorities[i];
            String user = String.valueOf(priority);
            dao.insertSelector(1, priority, user, null, null, null, ".*", null, null, null, null);
            expectedUsers.add(user);
        }

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);
        manager.load();

        List<ResourceGroupSelector> selectors = manager.getSelectors();
        assertThat(selectors).hasSize(expectedUsers.size());

        // when we load the selectors we expect the selector list to be ordered by priority
        expectedUsers.sort(Comparator.<String>comparingInt(Integer::parseInt).reversed());

        for (int i = 0; i < numberOfUsers; i++) {
            Optional<Pattern> user = ((StaticSelector) selectors.get(i)).getUserRegex();
            assertThat(user).isPresent();
            assertThat(user.get().pattern()).isEqualTo(expectedUsers.get(i));
        }
    }

    @Test
    public void testInvalidConfiguration()
    {
        H2DaoProvider daoProvider = setup("selectors");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "100%", 100, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(
                _ -> {},
                new DbResourceGroupConfig().setMaxRefreshInterval(new io.airlift.units.Duration(2, MILLISECONDS)).setRefreshInterval(new io.airlift.units.Duration(1, MILLISECONDS)),
                daoProvider.get(),
                ENVIRONMENT);

        assertThatThrownBy(manager::getSelectors)
                .isInstanceOf(TrinoException.class)
                .hasMessage("No selectors are configured");
    }

    @Test
    public void testRefreshInterval()
    {
        H2DaoProvider daoProvider = setup("selectors");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "100%", 100, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(
                _ -> {},
                new DbResourceGroupConfig().setMaxRefreshInterval(new io.airlift.units.Duration(2, MILLISECONDS)).setRefreshInterval(new io.airlift.units.Duration(1, MILLISECONDS)),
                daoProvider.get(),
                ENVIRONMENT);

        dao.dropSelectorsTable();
        manager.load();

        assertTrinoExceptionThrownBy(manager::getSelectors)
                .hasMessage("Selectors cannot be fetched from database");

        assertTrinoExceptionThrownBy(manager::getRootGroups)
                .hasMessage("Root groups cannot be fetched from database");

        manager.destroy();
    }

    @Test
    public void testMatchByUserGroups()
    {
        H2DaoProvider daoProvider = setup("selectors");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "group", "100%", 100, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        dao.insertSelector(1, 1, null, "first matching|second matching", null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(
                _ -> {},
                new DbResourceGroupConfig().setMaxRefreshInterval(new io.airlift.units.Duration(2, MILLISECONDS)).setRefreshInterval(new io.airlift.units.Duration(1, MILLISECONDS)),
                daoProvider.get(),
                ENVIRONMENT);

        assertThat(manager.match(userGroupsSelectionCriteria("not matching"))).isEmpty();
        assertThat(manager.match(userGroupsSelectionCriteria("first matching")))
                .map(SelectionContext::getContext)
                .isEqualTo(Optional.of(new ResourceGroupIdTemplate("group")));
    }

    @Test
    public void testMatchByUsersAndGroups()
    {
        H2DaoProvider daoProvider = setup("selectors");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "group", "100%", 100, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        dao.insertSelector(1, 1, "Matching user", "Matching group", null, null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(
                _ -> {},
                new DbResourceGroupConfig().setMaxRefreshInterval(new io.airlift.units.Duration(2, MILLISECONDS)).setRefreshInterval(new io.airlift.units.Duration(1, MILLISECONDS)),
                daoProvider.get(),
                ENVIRONMENT);

        assertThat(manager.match(userAndUserGroupsSelectionCriteria("Matching user", "Not matching group"))).isEmpty();
        assertThat(manager.match(userAndUserGroupsSelectionCriteria("Not matching user", "Matching group"))).isEmpty();
        assertThat(manager.match(userAndUserGroupsSelectionCriteria("Matching user", "Matching group")))
                .map(SelectionContext::getContext)
                .isEqualTo(Optional.of(new ResourceGroupIdTemplate("group")));
    }

    @Test
    public void testMatchByOriginalUser()
    {
        H2DaoProvider daoProvider = setup("selectors");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "group", "100%", 100, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, "foo.+", null, null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(
                _ -> {},
                new DbResourceGroupConfig().setMaxRefreshInterval(new io.airlift.units.Duration(2, MILLISECONDS)).setRefreshInterval(new io.airlift.units.Duration(1, MILLISECONDS)),
                daoProvider.get(),
                ENVIRONMENT);

        assertThat(manager.match(identitySelectionCriteria("foo-usr", "other-usr", Optional.empty()))).isEmpty();
        assertThat(manager.match(identitySelectionCriteria("foo-usr", "other-usr", Optional.of("foo-usr")))).isEmpty();
        assertThat(manager.match(identitySelectionCriteria("other-usr", "foo-usr", Optional.empty())))
                .map(SelectionContext::getContext)
                .isEqualTo(Optional.of(new ResourceGroupIdTemplate("group")));
    }

    @Test
    public void testMatchByAuthenticatedUser()
    {
        H2DaoProvider daoProvider = setup("selectors");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "group", "100%", 100, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, "foo.+", null, null, null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(
                _ -> {},
                new DbResourceGroupConfig().setMaxRefreshInterval(new io.airlift.units.Duration(2, MILLISECONDS)).setRefreshInterval(new io.airlift.units.Duration(1, MILLISECONDS)),
                daoProvider.get(),
                ENVIRONMENT);

        assertThat(manager.match(identitySelectionCriteria("foo-usr", "foo-usr", Optional.empty()))).isEmpty();
        assertThat(manager.match(identitySelectionCriteria("foo-usr", "foo-usr", Optional.of("other-usr")))).isEmpty();
        assertThat(manager.match(identitySelectionCriteria("other-usr", "other-usr", Optional.of("foo-usr"))))
                .map(SelectionContext::getContext)
                .isEqualTo(Optional.of(new ResourceGroupIdTemplate("group")));
    }

    @Test
    public void testMatchByQueryText()
    {
        H2DaoProvider daoProvider = setup("selectors");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "group", "100%", 100, 100, 100, null, null, null, null, null, null, null, ENVIRONMENT);
        dao.insertSelector(1, 1, null, null, null, null, null, "(?s).+FROM tableX.*", null, null, null);

        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(
                _ -> {},
                new DbResourceGroupConfig().setMaxRefreshInterval(new io.airlift.units.Duration(2, MILLISECONDS)).setRefreshInterval(new io.airlift.units.Duration(1, MILLISECONDS)),
                daoProvider.get(),
                ENVIRONMENT);

        assertThat(manager.match(new SelectionCriteria(true, "user", ImmutableSet.of(), "originalUser", Optional.empty(), Optional.empty(), ImmutableSet.of(), EMPTY_RESOURCE_ESTIMATES, "SELECT * FROM tableY", Optional.empty()))).isEmpty();
        assertThat(manager.match(identitySelectionCriteria("user", "originalUser", Optional.empty())))
                .map(SelectionContext::getContext)
                .isEqualTo(Optional.of(new ResourceGroupIdTemplate("group")));
    }

    @RepeatedTest(10)
    public void testConfigurationUpdateIsNotLost()
    {
        // This test attempts to reproduce the following sequence:
        // 1. Load resource group configuration C1, which includes template T1.
        // 2. For query Q1, select template T1 and expand it into resource group R1.
        // 3. For query Q1, obtain C1 in DbResourceGroupConfigurationManager#configure.
        // 4. Load resource group configuration C2 with modified parameters for T1.
        //
        // If everything works correctly, C2 should eventually be applied to R1.
        // We want to avoid the following scenarios:
        // - C1, obtained in step 3, overwrites C2 applied to R1 in step 4, and no subsequent
        //   'load' applies C2 again.
        // - The 'load' in step 4 doesn't apply C2 to R1 because 'configure' hasn't created a
        //   mapping between T1 and R1 yet, and no subsequent 'load' detects the configuration change for T1.

        H2DaoProvider daoProvider = setup("test_lost_update");
        H2ResourceGroupsDao dao = daoProvider.get();
        dao.createResourceGroupsGlobalPropertiesTable();
        dao.createResourceGroupsTable();
        dao.createSelectorsTable();
        dao.insertResourceGroup(1, "global", "80%", 10, null, 1, null, null, null, null, null, null, null, ENVIRONMENT);
        dao.insertSelector(1, 1, null, "userGroup", null, null, null, null, null, null, null);
        DbResourceGroupConfigurationManager manager = new DbResourceGroupConfigurationManager(_ -> {}, new DbResourceGroupConfig(), daoProvider.get(), ENVIRONMENT);

        Optional<SelectionContext<ResourceGroupIdTemplate>> userGroup = manager.match(userGroupsSelectionCriteria("userGroup"));
        assertThat(userGroup.isPresent()).isTrue();
        SelectionContext<ResourceGroupIdTemplate> selectionContext = userGroup.get();

        InternalResourceGroup resourceGroup = new InternalResourceGroup("global", (_, _) -> {}, directExecutor());

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            dao.updateResourceGroup(1, "global", "80%", 10, null, 10, null, null, null, null, null, null, null, ENVIRONMENT);

            executor.submit(() -> {
                synchronized (resourceGroup) {
                    // Wait while holding the lock to increase the likelihood that 'load' and 'configure'
                    // will attempt to update the configuration simultaneously. Both need to acquire this
                    // lock to update the resource group.
                    Thread.sleep(10);
                }
                return null;
            });

            executor.submit(manager::load);

            manager.configure(resourceGroup, selectionContext);

            assertEventually(() -> {
                manager.load();
                assertThat(resourceGroup.getHardConcurrencyLimit()).isEqualTo(10);
            });
        }
    }

    private static void assertEqualsResourceGroup(
            InternalResourceGroup group,
            String softMemoryLimit,
            int maxQueued,
            int hardConcurrencyLimit,
            int softConcurrencyLimit,
            SchedulingPolicy schedulingPolicy,
            int schedulingWeight,
            boolean jmxExport,
            Duration softCpuLimit,
            Duration hardCpuLimit,
            String hardPhysicalDataScanLimit)
    {
        assertThat(group.getSoftMemoryLimitBytes()).isEqualTo(DataSize.valueOf(softMemoryLimit).toBytes());
        assertThat(group.getMaxQueuedQueries()).isEqualTo(maxQueued);
        assertThat(group.getHardConcurrencyLimit()).isEqualTo(hardConcurrencyLimit);
        assertThat(group.getSoftConcurrencyLimit()).isEqualTo(softConcurrencyLimit);
        assertThat(group.getSchedulingPolicy()).isEqualTo(schedulingPolicy);
        assertThat(group.getSchedulingWeight()).isEqualTo(schedulingWeight);
        assertThat(group.getJmxExport()).isEqualTo(jmxExport);
        assertThat(group.getSoftCpuLimit()).isEqualTo(softCpuLimit);
        assertThat(group.getHardCpuLimit()).isEqualTo(hardCpuLimit);
        assertThat(group.getHardPhysicalDataScanLimitBytes()).isEqualTo(DataSize.valueOf(hardPhysicalDataScanLimit).toBytes());
    }

    private static SelectionCriteria userGroupsSelectionCriteria(String... groups)
    {
        return new SelectionCriteria(true, "test_user", ImmutableSet.copyOf(groups), "test_user", Optional.empty(), Optional.empty(), ImmutableSet.of(), EMPTY_RESOURCE_ESTIMATES, QUERY, Optional.empty());
    }

    private static SelectionCriteria userAndUserGroupsSelectionCriteria(String user, String group, String... groups)
    {
        return new SelectionCriteria(
                true,
                user,
                ImmutableSet.<String>builder()
                        .add(group)
                        .add(groups).build(),
                user,
                Optional.empty(),
                Optional.empty(),
                ImmutableSet.of(),
                EMPTY_RESOURCE_ESTIMATES,
                QUERY,
                Optional.empty());
    }

    private static SelectionCriteria identitySelectionCriteria(String user, String originalUser, Optional<String> authenticatedUser)
    {
        return new SelectionCriteria(true, user, ImmutableSet.of(), originalUser, authenticatedUser, Optional.empty(), ImmutableSet.of(), EMPTY_RESOURCE_ESTIMATES, QUERY, Optional.empty());
    }
}
