package switchx.research;

/** What {@code clear()} reports to listeners (decision D6). */
public enum ClearEvents {
    /** No event at all (the default). */
    NONE,
    /** One {@code entryDeleted} per removed entry. */
    PER_ENTRY,
    /** One {@link MapListener#entriesCleared} call per {@code clear()}. */
    CLEARED
}
