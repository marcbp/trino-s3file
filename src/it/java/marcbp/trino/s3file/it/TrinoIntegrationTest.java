package marcbp.trino.s3file.it;

import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;

abstract class TrinoIntegrationTest {
    static TrinoIntegrationEnvironment environment;

    // JUnit closes the shared environment when the root test context ends.
    @RegisterExtension
    static final BeforeAllCallback setup = context -> {
        var store = context.getRoot().getStore(ExtensionContext.Namespace.create(TrinoIntegrationTest.class));
        environment = store.get(TrinoIntegrationEnvironment.class, TrinoIntegrationEnvironment.class);
        if (environment == null) {
            environment = TrinoIntegrationEnvironment.create();
            store.put(TrinoIntegrationEnvironment.class, environment);
            environment.awaitReadiness();
            environment.seedSampleData();
        }
    };
}
