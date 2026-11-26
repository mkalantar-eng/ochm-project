package switchx.research;

/** Callbacks from a factory-owned map to its {@link CacheFactory}. */
interface CacheHooks {
    /** The map created its expiry index (its first TTL write). */
    void wheelCreated(ConcurrentHashMap<?,?> map);
}
