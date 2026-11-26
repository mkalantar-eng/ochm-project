package switchx.research;

/** Callbacks from a factory-owned map to its {@link CacheFactory}. */
interface CacheHooks {
    /** The map created its expiry index (its first TTL write). */
    void wheelCreated(ObservableConcurrentHashMap<?,?> map);

    /**
     * The factory's mode-D dispatcher, created and started on first use;
     * null if the factory is closed.
     */
    EventDispatcher eventDispatcher();
}
