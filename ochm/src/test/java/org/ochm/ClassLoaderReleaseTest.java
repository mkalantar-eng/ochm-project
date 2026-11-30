package org.ochm;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.ref.WeakReference;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;

/**
 * An application server loads OCHM with each deployment's class loader and
 * runs requests on pooled threads that outlive the deployment. Using a map
 * on such a thread must not keep the class loader reachable after undeploy.
 */
class ClassLoaderReleaseTest {

    /** Loaded by the deployment's class loader in the test, not by the test's own. */
    public static final class DeployedListener implements MapListener<Object,Object> {
        /** What a request does: a map with a SYNC_AFTER_LOCK listener, one write. */
        public static void handleRequest() {
            var m = new ObservableConcurrentHashMap<Object,Object>();
            m.addMapListener(new DeployedListener());
            m.put("k", "v");
            m.put("k", "w");
            m.remove("k");
        }
    }

    @Test
    void aLongLivedThreadDoesNotPinTheClassLoaderAfterUndeploy() throws Exception {
        var ref = deployUseUndeploy();        // on this thread, which stays alive
        for (var i = 0; i < 50 && ref.get() != null; i++) {
            System.gc();
            Thread.sleep(20);
        }
        assertNull(ref.get(), "the undeployed class loader is still reachable from this thread");
    }

    private static WeakReference<ClassLoader> deployUseUndeploy() throws Exception {
        URL[] classpath = {
            location(ObservableConcurrentHashMap.class),   // target/classes
            location(ClassLoaderReleaseTest.class)         // target/test-classes
        };
        var deployment = new URLClassLoader(classpath, ClassLoader.getPlatformClassLoader());
        var listener = deployment.loadClass(DeployedListener.class.getName());
        assertNotSame(DeployedListener.class, listener, "loaded separately, as a deployment would");
        listener.getMethod("handleRequest").invoke(null);
        deployment.close();
        return new WeakReference<>(deployment);
    }

    private static URL location(Class<?> c) throws Exception {
        return Path.of(c.getProtectionDomain().getCodeSource().getLocation().toURI()).toUri().toURL();
    }
}
