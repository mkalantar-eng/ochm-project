/*
 * DO NOT ALTER OR REMOVE COPYRIGHT NOTICES OR THIS FILE HEADER.
 *
 * This code is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License version 2 only, as
 * published by the Free Software Foundation.  Oracle designates this
 * particular file as subject to the "Classpath" exception as provided
 * by Oracle in the LICENSE file that accompanied this code.
 *
 * This code is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General Public License
 * version 2 for more details (a copy is included in the LICENSE file that
 * accompanied this code).
 *
 * You should have received a copy of the GNU General Public License version
 * 2 along with this work; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301 USA.
 *
 * Please contact Oracle, 500 Oracle Parkway, Redwood Shores, CA 94065 USA
 * or visit www.oracle.com if you need additional information or have any
 * questions.
 */

/*
 * This file is available under and governed by the GNU General Public
 * License version 2 only, as published by the Free Software Foundation.
 * However, the following notice accompanied the original version of this
 * file:
 *
 * Written by Doug Lea with assistance from members of JCP JSR-166
 * Expert Group and released to the public domain, as explained at
 * http://creativecommons.org/publicdomain/zero/1.0/
 */

package org.ochm;

import java.io.ObjectStreamField;
import java.io.Serial;
import java.io.Serializable;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.time.Duration;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Collection;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.Spliterator;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountedCompleter;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.DoubleBinaryOperator;
import java.util.function.Function;
import java.util.function.IntBinaryOperator;
import java.util.function.LongBinaryOperator;
import java.util.function.Predicate;
import java.util.function.ToDoubleBiFunction;
import java.util.function.ToDoubleFunction;
import java.util.function.ToIntBiFunction;
import java.util.function.ToIntFunction;
import java.util.function.ToLongBiFunction;
import java.util.function.ToLongFunction;
import java.util.stream.Stream;
import jdk.internal.access.JavaUtilConcurrentTLRAccess;
import jdk.internal.access.SharedSecrets;
import jdk.internal.misc.Unsafe;
import jdk.internal.util.ArraysSupport;
import jdk.internal.vm.annotation.Stable;

/**
 * A fork of the JDK 25 {@link java.util.concurrent.ConcurrentHashMap}
 * that adds <b>per-entry expiry</b> ({@link ExpiringMap}) and <b>change
 * events</b> ({@link ObservableMap}) while keeping its lock-free reads and
 * per-bin locking (design: {@code docs/architecture.md}). Program against
 * {@link ExpiringMap}, {@link ObservableMap} or {@link java.util.concurrent.ConcurrentMap};
 * use {@link CacheFactory} for several named caches that share a
 * timekeeper and event threads.
 *
 * <h2>What this class adds</h2>
 *
 * <ul>
 * <li><b>Expiry.</b> Every entry may have a time-to-live, set by the
 *     map's default ({@link #ObservableConcurrentHashMap(int, Duration)})
 *     or per write ({@link #put(Object, Object, Duration)} and the other
 *     TTL forms). Expired entries are invisible to every read at once and
 *     are removed lazily: by the write that meets one, by bounded
 *     maintenance that writers run once per tick (about 268 ms), or by
 *     {@link #expireNow()}. A standalone map starts no threads. Writes
 *     without a TTL argument reset the entry's TTL to the default; see
 *     {@link ExpiringMap} for the full rules.</li>
 * <li><b>Events.</b> {@link MapListener}s registered for all entries or
 *     for one key receive inserts, updates and deletes (explicit or
 *     expired, each expiry exactly once), never reads. They run after the
 *     bin lock is released ({@link Delivery#SYNC_AFTER_LOCK}, the
 *     default), under it ({@link Delivery#SYNC_UNDER_LOCK}, strict per-key
 *     order), or on a factory's dispatcher threads ({@link Delivery#ASYNC}).
 *     What {@code clear()} reports is set by {@link #setClearEvents}.</li>
 * <li><b>Cost.</b> A map that never sees a TTL or a listener pays a few
 *     branches per operation: its nodes carry an extra deadline field
 *     (8 bytes per entry), and reads, writes and traversals take the JDK
 *     code paths otherwise.</li>
 * </ul>
 *
 * <p>Differences from {@code ConcurrentHashMap} beyond these additions:
 * {@link #size}, {@link #isEmpty} and {@link #mappingCount} may count
 * expired entries not yet removed (reads never remove entries);
 * {@code equals} and {@code hashCode} use the live entries only. The
 * serialized form holds the live entries with their remaining TTLs, not
 * the listeners.
 *
 * <h2>Behaviour inherited from {@code ConcurrentHashMap}</h2>
 *
 * <p>The rest of this description is the JDK's, and holds unchanged.
 *
 * <p>A hash table supporting full concurrency of retrievals and
 * high expected concurrency for updates. This class obeys the
 * same functional specification as {@link Hashtable}, and
 * includes versions of methods corresponding to each method of
 * {@code Hashtable}. However, even though all operations are
 * thread-safe, retrieval operations do <em>not</em> entail locking,
 * and there is <em>not</em> any support for locking the entire table
 * in a way that prevents all access.  This class is fully
 * interoperable with {@code Hashtable} in programs that rely on its
 * thread safety but not on its synchronization details.
 *
 * <p>Retrieval operations (including {@code get}) generally do not
 * block, so may overlap with update operations (including {@code put}
 * and {@code remove}). Retrievals reflect the results of the most
 * recently <em>completed</em> update operations holding upon their
 * onset. (More formally, an update operation for a given key bears a
 * <em>happens-before</em> relation with any (non-null) retrieval for
 * that key reporting the updated value.)  For aggregate operations
 * such as {@code putAll} and {@code clear}, concurrent retrievals may
 * reflect insertion or removal of only some entries.  Similarly,
 * Iterators, Spliterators and Enumerations return elements reflecting the
 * state of the hash table at some point at or since the creation of the
 * iterator/enumeration.  They do <em>not</em> throw {@link
 * java.util.ConcurrentModificationException ConcurrentModificationException}.
 * However, iterators are designed to be used by only one thread at a time.
 * Bear in mind that the results of aggregate status methods including
 * {@code size}, {@code isEmpty}, and {@code containsValue} are typically
 * useful only when a map is not undergoing concurrent updates in other threads.
 * Otherwise the results of these methods reflect transient states
 * that may be adequate for monitoring or estimation purposes, but not
 * for program control.
 *
 * <p>The table is dynamically expanded when there are too many
 * collisions (i.e., keys that have distinct hash codes but fall into
 * the same slot modulo the table size), with the expected average
 * effect of maintaining roughly two bins per mapping (corresponding
 * to a 0.75 load factor threshold for resizing). There may be much
 * variance around this average as mappings are added and removed, but
 * overall, this maintains a commonly accepted time/space tradeoff for
 * hash tables.  However, resizing this or any other kind of hash
 * table may be a relatively slow operation. When possible, it is a
 * good idea to provide a size estimate as an optional {@code
 * initialCapacity} constructor argument. An additional optional
 * {@code loadFactor} constructor argument provides a further means of
 * customizing initial table capacity by specifying the table density
 * to be used in calculating the amount of space to allocate for the
 * given number of elements.  Also, for compatibility with previous
 * versions of this class, constructors may optionally specify an
 * expected {@code concurrencyLevel} as an additional hint for
 * internal sizing.  Note that using many keys with exactly the same
 * {@code hashCode()} is a sure way to slow down performance of any
 * hash table. To ameliorate impact, when keys are {@link Comparable},
 * this class may use comparison order among keys to help break ties.
 *
 * <p>A {@link Set} projection of a ObservableConcurrentHashMap may be created
 * (using {@link #newKeySet()} or {@link #newKeySet(int)}), or viewed
 * (using {@link #keySet(Object)} when only keys are of interest, and the
 * mapped values are (perhaps transiently) not used or all take the
 * same mapping value.
 *
 * <p>A ObservableConcurrentHashMap can be used as a scalable frequency map (a
 * form of histogram or multiset) by using {@link
 * java.util.concurrent.atomic.LongAdder} values and initializing via
 * {@link #computeIfAbsent computeIfAbsent}. For example, to add a count
 * to a {@code ObservableConcurrentHashMap<String,LongAdder> freqs}, you can use
 * {@code freqs.computeIfAbsent(key, k -> new LongAdder()).increment();}
 *
 * <p>This class and its views and iterators implement all of the
 * <em>optional</em> methods of the {@link Map} and {@link Iterator}
 * interfaces.
 *
 * <p>Like {@link Hashtable} but unlike {@link HashMap}, this class
 * does <em>not</em> allow {@code null} to be used as a key or value.
 *
 * <p>ConcurrentHashMaps support a set of sequential and parallel bulk
 * operations that, unlike most {@link Stream} methods, are designed
 * to be safely, and often sensibly, applied even with maps that are
 * being concurrently updated by other threads; for example, when
 * computing a snapshot summary of the values in a shared registry.
 * There are three kinds of operation, each with four forms, accepting
 * functions with keys, values, entries, and (key, value) pairs as
 * arguments and/or return values. Because the elements of a
 * ObservableConcurrentHashMap are not ordered in any particular way, and may be
 * processed in different orders in different parallel executions, the
 * correctness of supplied functions should not depend on any
 * ordering, or on any other objects or values that may transiently
 * change while computation is in progress; and except for forEach
 * actions, should ideally be side-effect-free. Bulk operations on
 * {@link Entry} objects do not support method {@code setValue}.
 *
 * <ul>
 * <li>forEach: Performs a given action on each element.
 * A variant form applies a given transformation on each element
 * before performing the action.
 *
 * <li>search: Returns the first available non-null result of
 * applying a given function on each element; skipping further
 * search when a result is found.
 *
 * <li>reduce: Accumulates each element.  The supplied reduction
 * function cannot rely on ordering (more formally, it should be
 * both associative and commutative).  There are five variants:
 *
 * <ul>
 *
 * <li>Plain reductions. (There is not a form of this method for
 * (key, value) function arguments since there is no corresponding
 * return type.)
 *
 * <li>Mapped reductions that accumulate the results of a given
 * function applied to each element.
 *
 * <li>Reductions to scalar doubles, longs, and ints, using a
 * given basis value.
 *
 * </ul>
 * </ul>
 *
 * <p>These bulk operations accept a {@code parallelismThreshold}
 * argument. Methods proceed sequentially if the current map size is
 * estimated to be less than the given threshold. Using a value of
 * {@code Long.MAX_VALUE} suppresses all parallelism.  Using a value
 * of {@code 1} results in maximal parallelism by partitioning into
 * enough subtasks to fully utilize the {@link
 * ForkJoinPool#commonPool()} that is used for all parallel
 * computations. Normally, you would initially choose one of these
 * extreme values, and then measure performance of using in-between
 * values that trade off overhead versus throughput.
 *
 * <p>The concurrency properties of bulk operations follow
 * from those of ObservableConcurrentHashMap: Any non-null result returned
 * from {@code get(key)} and related access methods bears a
 * happens-before relation with the associated insertion or
 * update.  The result of any bulk operation reflects the
 * composition of these per-element relations (but is not
 * necessarily atomic with respect to the map as a whole unless it
 * is somehow known to be quiescent).  Conversely, because keys
 * and values in the map are never null, null serves as a reliable
 * atomic indicator of the current lack of any result.  To
 * maintain this property, null serves as an implicit basis for
 * all non-scalar reduction operations. For the double, long, and
 * int versions, the basis should be one that, when combined with
 * any other value, returns that other value (more formally, it
 * should be the identity element for the reduction). Most common
 * reductions have these properties; for example, computing a sum
 * with basis 0 or a minimum with basis MAX_VALUE.
 *
 * <p>Search and transformation functions provided as arguments
 * should similarly return null to indicate the lack of any result
 * (in which case it is not used). In the case of mapped
 * reductions, this also enables transformations to serve as
 * filters, returning null (or, in the case of primitive
 * specializations, the identity basis) if the element should not
 * be combined. You can create compound transformations and
 * filterings by composing them yourself under this "null means
 * there is nothing there now" rule before using them in search or
 * reduce operations.
 *
 * <p>Methods accepting and/or returning Entry arguments maintain
 * key-value associations. They may be useful for example when
 * finding the key for the greatest value. Note that "plain" Entry
 * arguments can be supplied using {@code new
 * AbstractMap.SimpleEntry(k,v)}.
 *
 * <p>Bulk operations may complete abruptly, throwing an
 * exception encountered in the application of a supplied
 * function. Bear in mind when handling such exceptions that other
 * concurrently executing functions could also have thrown
 * exceptions, or would have done so if the first exception had
 * not occurred.
 *
 * <p>Speedups for parallel compared to sequential forms are common
 * but not guaranteed.  Parallel operations involving brief functions
 * on small maps may execute more slowly than sequential forms if the
 * underlying work to parallelize the computation is more expensive
 * than the computation itself.  Similarly, parallelization may not
 * lead to much actual parallelism if all processors are busy
 * performing unrelated tasks.
 *
 * <p>All arguments to all task methods must be non-null.
 *
 * <p>This class is a member of the
 * <a href="{@docRoot}/java.base/java/util/package-summary.html#CollectionsFramework">
 * Java Collections Framework</a>.
 *
 * @since 1.5 (as java.util.concurrent.ConcurrentHashMap)
 * @author Doug Lea
 * @param <K> the type of keys maintained by this map
 * @param <V> the type of mapped values
 */
public class ObservableConcurrentHashMap<K,V> extends AbstractMap<K,V>
    implements ExpiringMap<K,V>, Serializable {
    @Serial private static final long serialVersionUID = 7249069246763182397L;

    /*
     * Overview:
     *
     * The primary design goal of this hash table is to maintain
     * concurrent readability (typically method get(), but also
     * iterators and related methods) while minimizing update
     * contention. Secondary goals are to keep space consumption about
     * the same or better than java.util.HashMap, and to support high
     * initial insertion rates on an empty table by many threads.
     *
     * This map usually acts as a binned (bucketed) hash table.  Each
     * key-value mapping is held in a Node.  Most nodes are instances
     * of the basic Node class with hash, key, value, and next
     * fields. However, various subclasses exist: TreeNodes are
     * arranged in balanced trees, not lists.  TreeBins hold the roots
     * of sets of TreeNodes. ForwardingNodes are placed at the heads
     * of bins during resizing. ReservationNodes are used as
     * placeholders while establishing values in computeIfAbsent and
     * related methods.  The types TreeBin, ForwardingNode, and
     * ReservationNode do not hold normal user keys, values, or
     * hashes, and are readily distinguishable during search etc
     * because they have negative hash fields and null key and value
     * fields. (These special nodes are either uncommon or transient,
     * so the impact of carrying around some unused fields is
     * insignificant.)
     *
     * The table is lazily initialized to a power-of-two size upon the
     * first insertion.  Each bin in the table normally contains a
     * list of Nodes (most often, the list has only zero or one Node).
     * Table accesses require volatile/atomic reads, writes, and
     * CASes.  Because there is no other way to arrange this without
     * adding further indirections, we use intrinsics
     * (jdk.internal.misc.Unsafe) operations.
     *
     * We use the top (sign) bit of Node hash fields for control
     * purposes -- it is available anyway because of addressing
     * constraints.  Nodes with negative hash fields are specially
     * handled or ignored in map methods.
     *
     * Insertion (via put or its variants) of the first node in an
     * empty bin is performed by just CASing it to the bin.  This is
     * by far the most common case for put operations under most
     * key/hash distributions.  Other update operations (insert,
     * delete, and replace) require locks.  We do not want to waste
     * the space required to associate a distinct lock object with
     * each bin, so instead use the first node of a bin list itself as
     * a lock. Locking support for these locks relies on builtin
     * "synchronized" monitors.
     *
     * Using the first node of a list as a lock does not by itself
     * suffice though: When a node is locked, any update must first
     * validate that it is still the first node after locking it, and
     * retry if not. Because new nodes are always appended to lists,
     * once a node is first in a bin, it remains first until deleted
     * or the bin becomes invalidated (upon resizing).
     *
     * The main disadvantage of per-bin locks is that other update
     * operations on other nodes in a bin list protected by the same
     * lock can stall, for example when user equals() or mapping
     * functions take a long time.  However, statistically, under
     * random hash codes, this is not a common problem.  Ideally, the
     * frequency of nodes in bins follows a Poisson distribution
     * (http://en.wikipedia.org/wiki/Poisson_distribution) with a
     * parameter of about 0.5 on average, given the resizing threshold
     * of 0.75, although with a large variance because of resizing
     * granularity. Ignoring variance, the expected occurrences of
     * list size k are (exp(-0.5) * pow(0.5, k) / factorial(k)). The
     * first values are:
     *
     * 0:    0.60653066
     * 1:    0.30326533
     * 2:    0.07581633
     * 3:    0.01263606
     * 4:    0.00157952
     * 5:    0.00015795
     * 6:    0.00001316
     * 7:    0.00000094
     * 8:    0.00000006
     * more: less than 1 in ten million
     *
     * Lock contention probability for two threads accessing distinct
     * elements is roughly 1 / (8 * #elements) under random hashes.
     *
     * Actual hash code distributions encountered in practice
     * sometimes deviate significantly from uniform randomness.  This
     * includes the case when N > (1<<30), so some keys MUST collide.
     * Similarly for dumb or hostile usages in which multiple keys are
     * designed to have identical hash codes or ones that differs only
     * in masked-out high bits. So we use a secondary strategy that
     * applies when the number of nodes in a bin exceeds a
     * threshold. These TreeBins use a balanced tree to hold nodes (a
     * specialized form of red-black trees), bounding search time to
     * O(log N).  Each search step in a TreeBin is at least twice as
     * slow as in a regular list, but given that N cannot exceed
     * (1<<64) (before running out of addresses) this bounds search
     * steps, lock hold times, etc, to reasonable constants (roughly
     * 100 nodes inspected per operation worst case) so long as keys
     * are Comparable (which is very common -- String, Long, etc).
     * TreeBin nodes (TreeNodes) also maintain the same "next"
     * traversal pointers as regular nodes, so can be traversed in
     * iterators in the same way.
     *
     * The table is resized when occupancy exceeds a percentage
     * threshold (nominally, 0.75, but see below).  Any thread
     * noticing an overfull bin may assist in resizing after the
     * initiating thread allocates and sets up the replacement array.
     * However, rather than stalling, these other threads may proceed
     * with insertions etc.  The use of TreeBins shields us from the
     * worst case effects of overfilling while resizes are in
     * progress.  Resizing proceeds by transferring bins, one by one,
     * from the table to the next table. However, threads claim small
     * blocks of indices to transfer (via field transferIndex) before
     * doing so, reducing contention.  A generation stamp in field
     * sizeCtl ensures that resizings do not overlap. Because we are
     * using power-of-two expansion, the elements from each bin must
     * either stay at same index, or move with a power of two
     * offset. We eliminate unnecessary node creation by catching
     * cases where old nodes can be reused because their next fields
     * won't change.  On average, only about one-sixth of them need
     * cloning when a table doubles. The nodes they replace will be
     * garbage collectible as soon as they are no longer referenced by
     * any reader thread that may be in the midst of concurrently
     * traversing table.  Upon transfer, the old table bin contains
     * only a special forwarding node (with hash field "MOVED") that
     * contains the next table as its key. On encountering a
     * forwarding node, access and update operations restart, using
     * the new table.
     *
     * Each bin transfer requires its bin lock, which can stall
     * waiting for locks while resizing. However, because other
     * threads can join in and help resize rather than contend for
     * locks, average aggregate waits become shorter as resizing
     * progresses.  The transfer operation must also ensure that all
     * accessible bins in both the old and new table are usable by any
     * traversal.  This is arranged in part by proceeding from the
     * last bin (table.length - 1) up towards the first.  Upon seeing
     * a forwarding node, traversals (see class Traverser) arrange to
     * move to the new table without revisiting nodes.  To ensure that
     * no intervening nodes are skipped even when moved out of order,
     * a stack (see class TableStack) is created on first encounter of
     * a forwarding node during a traversal, to maintain its place if
     * later processing the current table. The need for these
     * save/restore mechanics is relatively rare, but when one
     * forwarding node is encountered, typically many more will be.
     * So Traversers use a simple caching scheme to avoid creating so
     * many new TableStack nodes. (Thanks to Peter Levart for
     * suggesting use of a stack here.)
     *
     * The traversal scheme also applies to partial traversals of
     * ranges of bins (via an alternate Traverser constructor)
     * to support partitioned aggregate operations.  Also, read-only
     * operations give up if ever forwarded to a null table, which
     * provides support for shutdown-style clearing, which is also not
     * currently implemented.
     *
     * Lazy table initialization minimizes footprint until first use,
     * and also avoids resizings when the first operation is from a
     * putAll, constructor with map argument, or deserialization.
     * These cases attempt to override the initial capacity settings,
     * but harmlessly fail to take effect in cases of races.
     *
     * The element count is maintained using a specialization of
     * LongAdder. We need to incorporate a specialization rather than
     * just use a LongAdder in order to access implicit
     * contention-sensing that leads to creation of multiple
     * CounterCells.  The counter mechanics avoid contention on
     * updates but can encounter cache thrashing if read too
     * frequently during concurrent access. To avoid reading so often,
     * resizing under contention is attempted only upon adding to a
     * bin already holding two or more nodes. Under uniform hash
     * distributions, the probability of this occurring at threshold
     * is around 13%, meaning that only about 1 in 8 puts check
     * threshold (and after resizing, many fewer do so).
     *
     * TreeBins use a special form of comparison for search and
     * related operations (which is the main reason we cannot use
     * existing collections such as TreeMaps). TreeBins contain
     * Comparable elements, but may contain others, as well as
     * elements that are Comparable but not necessarily Comparable for
     * the same T, so we cannot invoke compareTo among them. To handle
     * this, the tree is ordered primarily by hash value, then by
     * Comparable.compareTo order if applicable.  On lookup at a node,
     * if elements are not comparable or compare as 0 then both left
     * and right children may need to be searched in the case of tied
     * hash values. (This corresponds to the full list search that
     * would be necessary if all elements were non-Comparable and had
     * tied hashes.) On insertion, to keep a total ordering (or as
     * close as is required here) across rebalancings, we compare
     * classes and identityHashCodes as tie-breakers. The red-black
     * balancing code is updated from pre-jdk-collections
     * (http://gee.cs.oswego.edu/dl/classes/collections/RBCell.java)
     * based in turn on Cormen, Leiserson, and Rivest "Introduction to
     * Algorithms" (CLR).
     *
     * TreeBins also require an additional locking mechanism.  While
     * list traversal is always possible by readers even during
     * updates, tree traversal is not, mainly because of tree-rotations
     * that may change the root node and/or its linkages.  TreeBins
     * include a simple read-write lock mechanism parasitic on the
     * main bin-synchronization strategy: Structural adjustments
     * associated with an insertion or removal are already bin-locked
     * (and so cannot conflict with other writers) but must wait for
     * ongoing readers to finish. Since there can be only one such
     * waiter, we use a simple scheme using a single "waiter" field to
     * block writers.  However, readers need never block.  If the root
     * lock is held, they proceed along the slow traversal path (via
     * next-pointers) until the lock becomes available or the list is
     * exhausted, whichever comes first. These cases are not fast, but
     * maximize aggregate expected throughput.
     *
     * Maintaining API and serialization compatibility with previous
     * versions of this class introduces several oddities. Mainly: We
     * leave untouched but unused constructor arguments referring to
     * concurrencyLevel. We accept a loadFactor constructor argument,
     * but apply it only to initial table capacity (which is the only
     * time that we can guarantee to honor it.) We also declare an
     * unused "Segment" class that is instantiated in minimal form
     * only when serializing.
     *
     * Also, solely for compatibility with previous versions of this
     * class, it extends AbstractMap, even though all of its methods
     * are overridden, so it is just useless baggage.
     *
     * This file is organized to make things a little easier to follow
     * while reading than they might otherwise: First the main static
     * declarations and utilities, then fields, then main public
     * methods (with a few factorings of multiple public methods into
     * internal ones), then sizing methods, trees, traversers, and
     * bulk operations.
     */

    /* ---------------- Constants -------------- */

    /**
     * The largest possible table capacity.  This value must be
     * exactly 1<<30 to stay within Java array allocation and indexing
     * bounds for power of two table sizes, and is further required
     * because the top two bits of 32bit hash fields are used for
     * control purposes.
     */
    private static final int MAXIMUM_CAPACITY = 1 << 30;

    /**
     * The default initial table capacity.  Must be a power of 2
     * (i.e., at least 1) and at most MAXIMUM_CAPACITY.
     */
    private static final int DEFAULT_CAPACITY = 16;

    /**
     * The largest possible (non-power of two) array size.
     * Needed by toArray and related methods.
     */
    static final int MAX_ARRAY_SIZE = ArraysSupport.SOFT_MAX_ARRAY_LENGTH;

    /**
     * The default concurrency level for this table. Unused but
     * defined for compatibility with previous versions of this class.
     */
    private static final int DEFAULT_CONCURRENCY_LEVEL = 16;

    /**
     * The load factor for this table. Overrides of this value in
     * constructors affect only the initial table capacity.  The
     * actual floating point value isn't normally used -- it is
     * simpler to use expressions such as {@code n - (n >>> 2)} for
     * the associated resizing threshold.
     */
    private static final float LOAD_FACTOR = 0.75f;

    /**
     * The bin count threshold for using a tree rather than list for a
     * bin.  Bins are converted to trees when adding an element to a
     * bin with at least this many nodes. The value must be greater
     * than 2, and should be at least 8 to mesh with assumptions in
     * tree removal about conversion back to plain bins upon
     * shrinkage.
     */
    static final int TREEIFY_THRESHOLD = 8;

    /**
     * The bin count threshold for untreeifying a (split) bin during a
     * resize operation. Should be less than TREEIFY_THRESHOLD, and at
     * most 6 to mesh with shrinkage detection under removal.
     */
    static final int UNTREEIFY_THRESHOLD = 6;

    /**
     * The smallest table capacity for which bins may be treeified.
     * (Otherwise the table is resized if too many nodes in a bin.)
     * The value should be at least 4 * TREEIFY_THRESHOLD to avoid
     * conflicts between resizing and treeification thresholds.
     */
    static final int MIN_TREEIFY_CAPACITY = 64;

    /**
     * Minimum number of rebinnings per transfer step. Ranges are
     * subdivided to allow multiple resizer threads.  This value
     * serves as a lower bound to avoid resizers encountering
     * excessive memory contention.  The value should be at least
     * DEFAULT_CAPACITY.
     */
    private static final int MIN_TRANSFER_STRIDE = 16;

    /**
     * The number of bits used for generation stamp in sizeCtl.
     * Must be at least 6 for 32bit arrays.
     */
    private static final int RESIZE_STAMP_BITS = 16;

    /**
     * The maximum number of threads that can help resize.
     * Must fit in 32 - RESIZE_STAMP_BITS bits.
     */
    private static final int MAX_RESIZERS = (1 << (32 - RESIZE_STAMP_BITS)) - 1;

    /**
     * The bit shift for recording size stamp in sizeCtl.
     */
    private static final int RESIZE_STAMP_SHIFT = 32 - RESIZE_STAMP_BITS;

    /*
     * Encodings for Node hash fields. See above for explanation.
     */
    static final int MOVED     = -1; // hash for forwarding nodes
    static final int TREEBIN   = -2; // hash for roots of trees
    static final int RESERVED  = -3; // hash for transient reservations
    static final int HASH_BITS = 0x7fffffff; // usable bits of normal node hash

    /** Number of CPUS, to place bounds on some sizings */
    static @Stable int NCPU;

    static {
        runtimeSetup();
    }

    // Called from JVM when loading an AOT cache.
    private static void runtimeSetup() {
        NCPU = Runtime.getRuntime().availableProcessors();
    }

    /**
     * Serialized pseudo-fields, provided only for jdk7 compatibility.
     * @serialField segments Segment[]
     *   The segments, each of which is a specialized hash table.
     * @serialField segmentMask int
     *   Mask value for indexing into segments. The upper bits of a
     *   key's hash code are used to choose the segment.
     * @serialField segmentShift int
     *   Shift value for indexing within segments.
     * @serialField expiryDefaultTtl long
     *   Default time-to-live in nanoseconds, or Long.MAX_VALUE for never.
     * @serialField maxSize long
     *   Maximum size, or 0 for none (absent in older streams: none).
     */
    private static final ObjectStreamField[] serialPersistentFields = {
        new ObjectStreamField("segments", Segment[].class),
        new ObjectStreamField("segmentMask", Integer.TYPE),
        new ObjectStreamField("segmentShift", Integer.TYPE),
        new ObjectStreamField("expiryDefaultTtl", Long.TYPE),
        new ObjectStreamField("maxSize", Long.TYPE),
    };

    /* ---------------- Nodes -------------- */

    /**
     * Key-value entry.  This class is never exported out as a
     * user-mutable Map.Entry (i.e., one supporting setValue; see
     * MapEntry below), but can be used for read-only traversals used
     * in bulk tasks.  Subclasses of Node with a negative hash field
     * are special, and contain null keys and values (but are never
     * exported).  Otherwise, keys and vals are never null.
     */
    static class Node<K,V> implements Entry<K,V> {
        final int hash;
        final K key;
        volatile V val;
        volatile Node<K,V> next;

        Node(int hash, K key, V val) {
            this.hash = hash;
            this.key = key;
            this.val = val;
        }

        Node(int hash, K key, V val, Node<K,V> next) {
            this(hash, key, val);
            this.next = next;
        }

        public final K getKey()     { return key; }
        public final V getValue()   { return val; }
        public final int hashCode() { return key.hashCode() ^ val.hashCode(); }
        public final String toString() {
            return mapEntryToString(key, val);
        }
        public final V setValue(V value) {
            throw new UnsupportedOperationException();
        }

        public final boolean equals(Object o) {
            Object k, v, u; Entry<?,?> e;
            return ((o instanceof Map.Entry) &&
                    (k = (e = (Entry<?,?>)o).getKey()) != null &&
                    (v = e.getValue()) != null &&
                    (k == key || k.equals(key)) &&
                    (v == (u = val) || v.equals(u)));
        }

        /**
         * Virtualized support for map.get(); overridden in subclasses.
         */
        Node<K,V> find(int h, Object k) {
            Node<K,V> e = this;
            if (k != null) {
                do {
                    K ek;
                    if (e.hash == h &&
                        ((ek = e.key) == k || (ek != null && k.equals(ek))))
                        return e;
                } while ((e = e.next) != null);
            }
            return null;
        }
    }

    /**
     * A node that can expire (see "Expiry support"). Plain {@code Node}s are
     * the JDK's (4 fields): entries that never had a TTL pay nothing for
     * expiry. An entry gets a TimedNode when it is written with a deadline;
     * a plain node that later gets one is replaced in its chain by a
     * TimedNode copy under the bin lock (store()). A TimedNode whose TTL is
     * removed keeps its class, with deadline 0. TreeNodes are TimedNodes, so
     * tree bins never need a replacement.
     *
     * Only TimedNodes are ever in the expiry index, and every Unsafe access
     * to DEADLINE or NEXTEXPIRY is on a reference typed TimedNode: on a plain
     * Node those offsets would address another object's memory.
     */
    static class TimedNode<K,V> extends Node<K,V> {
        /**
         * Expiry tick; 0 means the entry never expires. Deliberately not
         * volatile, so get() pays only a plain load: a new node's deadline
         * is written before the node is published; an existing node's
         * deadline is changed under the bin lock with a volatile store
         * (setDeadline) *before* its val, and lock-free readers load val
         * (acquire) before deadline. A reader that sees a new value
         * therefore sees its deadline.
         */
        int deadline;
        /**
         * Intrusive link in the expiry index: null when the node is not
         * indexed, else the next node in an intake stack, wheel slot or
         * overdue list (EXPIRY_END terminates every list).
         */
        volatile TimedNode<K,V> nextExpiry;

        TimedNode(int hash, K key, V val, Node<K,V> next) {
            super(hash, key, val, next);
        }

        TimedNode(int hash, K key, V val, Node<K,V> next, int deadline) {
            super(hash, key, val, next);
            this.deadline = deadline;
        }
    }

    /** The deadline of any node: 0 (never) for a plain Node. */
    static int deadlineOf(Node<?,?> n) {
        return (n instanceof TimedNode<?,?> t) ? t.deadline : 0;
    }

    /**
     * A copy of src linked to next, for transfer and untreeify: a
     * TimedNode carrying src's deadline if it has one, else a plain Node.
     * (A copy starts unindexed; the drain files it when the original's
     * index reference comes due, see expireKey.)
     */
    static <K,V> Node<K,V> copyOf(Node<K,V> src, Node<K,V> next) {
        int d = deadlineOf(src);
        return (d != 0) ? new TimedNode<K,V>(src.hash, src.key, src.val, next, d)
                        : new Node<K,V>(src.hash, src.key, src.val, next);
    }

    /** Copies src's deadline to a TreeNode copy (treeify, tree transfer). */
    static <K,V> TreeNode<K,V> carryDeadline(TreeNode<K,V> copy, Node<K,V> src) {
        int d;
        if ((d = deadlineOf(src)) != 0)
            copy.deadline = d;
        return copy;
    }

    /** True if deadline d has passed at tick nowTick (0 never expires). */
    static boolean expiredAt(int d, int nowTick) {
        return d != 0 && nowTick >= d;
    }

    /* ---------------- Static utilities -------------- */

    /**
     * Spreads (XORs) higher bits of hash to lower and also forces top
     * bit to 0. Because the table uses power-of-two masking, sets of
     * hashes that vary only in bits above the current mask will
     * always collide. (Among known examples are sets of Float keys
     * holding consecutive whole numbers in small tables.)  So we
     * apply a transform that spreads the impact of higher bits
     * downward. There is a tradeoff between speed, utility, and
     * quality of bit-spreading. Because many common sets of hashes
     * are already reasonably distributed (so don't benefit from
     * spreading), and because we use trees to handle large sets of
     * collisions in bins, we just XOR some shifted bits in the
     * cheapest possible way to reduce systematic lossage, as well as
     * to incorporate impact of the highest bits that would otherwise
     * never be used in index calculations because of table bounds.
     */
    static final int spread(int h) {
        return (h ^ (h >>> 16)) & HASH_BITS;
    }

    /**
     * Returns a power of two table size for the given desired capacity.
     * See Hackers Delight, sec 3.2
     */
    private static final int tableSizeFor(int c) {
        int n = -1 >>> Integer.numberOfLeadingZeros(c - 1);
        return (n < 0) ? 1 : (n >= MAXIMUM_CAPACITY) ? MAXIMUM_CAPACITY : n + 1;
    }

    /**
     * Returns x's Class if it is of the form "class C implements
     * Comparable<C>", else null.
     */
    static Class<?> comparableClassFor(Object x) {
        if (x instanceof Comparable) {
            Class<?> c; Type[] ts, as; ParameterizedType p;
            if ((c = x.getClass()) == String.class) // bypass checks
                return c;
            if ((ts = c.getGenericInterfaces()) != null) {
                for (Type t : ts) {
                    if ((t instanceof ParameterizedType) &&
                        ((p = (ParameterizedType)t).getRawType() ==
                         Comparable.class) &&
                        (as = p.getActualTypeArguments()) != null &&
                        as.length == 1 && as[0] == c) // type arg is c
                        return c;
                }
            }
        }
        return null;
    }

    /**
     * Returns k.compareTo(x) if x matches kc (k's screened comparable
     * class), else 0.
     */
    @SuppressWarnings("unchecked") // for cast to Comparable
    static int compareComparables(Class<?> kc, Object k, Object x) {
        return (x == null || x.getClass() != kc ? 0 :
                ((Comparable)k).compareTo(x));
    }

    /* ---------------- Table element access -------------- */

    /*
     * Atomic access methods are used for table elements as well as
     * elements of in-progress next table while resizing.  All uses of
     * the tab arguments must be null checked by callers.  All callers
     * also paranoically precheck that tab's length is not zero (or an
     * equivalent check), thus ensuring that any index argument taking
     * the form of a hash value anded with (length - 1) is a valid
     * index.  Note that, to be correct wrt arbitrary concurrency
     * errors by users, these checks must operate on local variables,
     * which accounts for some odd-looking inline assignments below.
     * Note that calls to setTabAt always occur within locked regions,
     * and so require only release ordering.
     */

    @SuppressWarnings("unchecked")
    static final <K,V> Node<K,V> tabAt(Node<K,V>[] tab, int i) {
        return (Node<K,V>)U.getReferenceAcquire(tab, ((long)i << ASHIFT) + ABASE);
    }

    static final <K,V> boolean casTabAt(Node<K,V>[] tab, int i,
                                        Node<K,V> c, Node<K,V> v) {
        return U.compareAndSetReference(tab, ((long)i << ASHIFT) + ABASE, c, v);
    }

    static final <K,V> void setTabAt(Node<K,V>[] tab, int i, Node<K,V> v) {
        U.putReferenceRelease(tab, ((long)i << ASHIFT) + ABASE, v);
    }

    /* ---------------- Fields -------------- */

    /**
     * The array of bins. Lazily initialized upon first insertion.
     * Size is always a power of two. Accessed directly by iterators.
     */
    transient volatile Node<K,V>[] table;

    /**
     * The next table to use; non-null only while resizing.
     */
    private transient volatile Node<K,V>[] nextTable;

    /**
     * Base counter value, used mainly when there is no contention,
     * but also as a fallback during table initialization
     * races. Updated via CAS.
     */
    private transient volatile long baseCount;

    /**
     * Table initialization and resizing control.  When negative, the
     * table is being initialized or resized: -1 for initialization,
     * else -(1 + the number of active resizing threads).  Otherwise,
     * when table is null, holds the initial table size to use upon
     * creation, or 0 for default. After initialization, holds the
     * next element count value upon which to resize the table.
     */
    private transient volatile int sizeCtl;

    /**
     * The next table index (plus one) to split while resizing.
     */
    private transient volatile int transferIndex;

    /**
     * Spinlock (locked via CAS) used when resizing and/or creating CounterCells.
     */
    private transient volatile int cellsBusy;

    /**
     * Table of counter cells. When non-null, size is a power of 2.
     */
    private transient volatile CounterCell[] counterCells;

    // views
    private transient KeySetView<K,V> keySet;
    private transient ValuesView<K,V> values;
    private transient EntrySetView<K,V> entrySet;

    // expiry (see "Expiry support"); reset by readObject, never serialized
    /** Time source for entry expiry. */
    private transient Ticker ticker = Ticker.system();
    /** ticker.read() at construction; ticks are counted from here. */
    private transient long expiryOrigin = ticker.read();
    /** Default TTL in nanoseconds, or TTL_NEVER. */
    private transient long defaultTtl = TTL_NEVER;
    /** Expiry index (its shards); created on the first write that sets a deadline. */
    private transient volatile ExpiryIndex<K,V> index;
    /**
     * Listener-free WriteOps shared by timed writes (see sharedOp): one
     * slot per thread stripe, SHARED_OP_STRIDE references apart so that
     * stripes do not share a cache line. Created on the first such write.
     */
    private transient volatile WriteOp[] sharedOps;

    /** Listener registrations; null when there are none (one volatile check per write). */
    private transient volatile ListenerSupport listeners;
    /** What clear() reports (decision D6). */
    private transient volatile ClearEvents clearEvents = ClearEvents.NONE;
    /**
     * Maximum size, or 0 for none (design §10.9): a write that would add
     * an entry while size() >= maxSize is dropped and reported through
     * rejectItem. Approximate under concurrent inserts. Serialized.
     */
    private transient volatile long maxSize;
    /** Inserts dropped because of maxSize; created on the first one. */
    private transient volatile java.util.concurrent.atomic.LongAdder rejectedInserts;
    /** A recent size sum (atMaxSize): lets inserts far below maxSize skip summing. */
    private transient volatile long sizeSeen;

    // Set by a CacheFactory before the map is published; defaults for
    // standalone maps. Not serialized.
    /** Cached tick for reads (factory timekeeper), or null: read the ticker. */
    transient TickClock cachedClock;
    /** Factory callbacks, or null. */
    transient CacheHooks hooks;
    /**
     * Caller-thread maintenance gate: 0 = standalone (drain when a tick
     * passed or work is left); n > 0 = only when the timekeeper is at
     * least n ticks behind (fallback); Integer.MAX_VALUE = never.
     */
    transient int callerDrainLag;
    transient int drainNodeBudget = DRAIN_NODE_BUDGET;
    transient long drainTimeBudget = DRAIN_TIME_BUDGET;
    transient int wheelSlots = WHEEL_SLOTS;
    /** Expiry shards for this map's index; 0: defaultExpiryShards(). Tests set it. */
    transient int expiryShards;
    /**
     * Mode-D dispatcher, set on the first ASYNC registration (factory
     * caches only); rejectedEvents is created first and is then non-null.
     */
    transient volatile EventDispatcher dispatcher;
    /** Mode-D events rejected because a lane was full (decision D8). */
    transient java.util.concurrent.atomic.LongAdder rejectedEvents;
    /** Mixed into the dispatcher lane hash, so caches spread differently. */
    transient int eventSeed;
    /** Set by destroyCacheNow: dispatchers drop this map's queued events. */
    transient volatile boolean eventsDiscarded;


    /* ---------------- Public operations -------------- */

    /**
     * Creates a new, empty map with the default initial table size (16).
     */
    public ObservableConcurrentHashMap() {
    }

    /**
     * Creates a new, empty map with an initial table size
     * accommodating the specified number of elements without the need
     * to dynamically resize.
     *
     * @param initialCapacity The implementation performs internal
     * sizing to accommodate this many elements.
     * @throws IllegalArgumentException if the initial capacity of
     * elements is negative
     */
    public ObservableConcurrentHashMap(int initialCapacity) {
        this(initialCapacity, LOAD_FACTOR, 1);
    }

    /**
     * Creates a new map with the same mappings as the given map.
     *
     * @param m the map
     */
    @SuppressWarnings("this-escape")
    public ObservableConcurrentHashMap(Map<? extends K, ? extends V> m) {
        this(m.size());
        putAll(m);
    }

    /**
     * Creates a new, empty map with an initial table size based on
     * the given number of elements ({@code initialCapacity}) and
     * initial table density ({@code loadFactor}).
     *
     * @param initialCapacity the initial capacity. The implementation
     * performs internal sizing to accommodate this many elements,
     * given the specified load factor.
     * @param loadFactor the load factor (table density) for
     * establishing the initial table size
     * @throws IllegalArgumentException if the initial capacity of
     * elements is negative or the load factor is nonpositive
     *
     * @since 1.6
     */
    public ObservableConcurrentHashMap(int initialCapacity, float loadFactor) {
        this(initialCapacity, loadFactor, 1);
    }

    /**
     * Creates a new, empty map with an initial table size based on
     * the given number of elements ({@code initialCapacity}), initial
     * table density ({@code loadFactor}), and number of concurrently
     * updating threads ({@code concurrencyLevel}).
     *
     * @param initialCapacity the initial capacity. The implementation
     * performs internal sizing to accommodate this many elements,
     * given the specified load factor.
     * @param loadFactor the load factor (table density) for
     * establishing the initial table size
     * @param concurrencyLevel the estimated number of concurrently
     * updating threads. The implementation may use this value as
     * a sizing hint.
     * @throws IllegalArgumentException if the initial capacity is
     * negative or the load factor or concurrencyLevel are
     * nonpositive
     */
    public ObservableConcurrentHashMap(int initialCapacity,
                             float loadFactor, int concurrencyLevel) {
        if (!(loadFactor > 0.0f) || initialCapacity < 0 || concurrencyLevel <= 0)
            throw new IllegalArgumentException();
        if (initialCapacity < concurrencyLevel)   // Use at least as many bins
            initialCapacity = concurrencyLevel;   // as estimated threads
        long size = (long)(1.0 + (long)initialCapacity / loadFactor);
        int cap = (size >= (long)MAXIMUM_CAPACITY) ?
            MAXIMUM_CAPACITY : tableSizeFor((int)size);
        this.sizeCtl = cap;
    }

    /**
     * Creates a new, empty map whose entries expire after the given
     * default time-to-live, counted from each write (expire-after-write).
     *
     * @param initialCapacity as for {@link #ObservableConcurrentHashMap(int)}
     * @param defaultTtl a positive TTL, or {@link #EXPIRY_NEVER}
     * @throws IllegalArgumentException if initialCapacity is negative or
     *         defaultTtl is zero, negative or {@link #KEEP_TTL}
     * @throws NullPointerException if defaultTtl is null
     */
    public ObservableConcurrentHashMap(int initialCapacity, Duration defaultTtl) {
        this(initialCapacity, defaultTtl, Ticker.system());
    }

    /**
     * For CacheFactory: a validated default TTL code and the factory's
     * ticker and time origin, so all its caches share one tick scale.
     */
    ObservableConcurrentHashMap(int initialCapacity, long defaultTtlCode, Ticker ticker, long origin) {
        this(initialCapacity, LOAD_FACTOR, 1);
        this.ticker = ticker;
        this.expiryOrigin = origin;
        this.defaultTtl = defaultTtlCode;
    }

    /**
     * As {@link #ObservableConcurrentHashMap(int, Duration)}, reading time from
     * the given ticker (tests use a manual one).
     *
     * @param initialCapacity as for {@link #ObservableConcurrentHashMap(int)}
     * @param defaultTtl a positive TTL, or {@link #EXPIRY_NEVER}
     * @param ticker the monotonic nanosecond time source
     * @throws IllegalArgumentException if initialCapacity is negative or
     *         defaultTtl is zero, negative or {@link #KEEP_TTL}
     * @throws NullPointerException if defaultTtl or ticker is null
     */
    public ObservableConcurrentHashMap(int initialCapacity, Duration defaultTtl, Ticker ticker) {
        this(initialCapacity, LOAD_FACTOR, 1);
        long ttl = ttlCode(defaultTtl);
        if (ticker == null)
            throw new NullPointerException();
        if (ttl == TTL_EXPIRED || ttl == TTL_KEEP)
            throw new IllegalArgumentException(
                "default TTL must be positive or EXPIRY_NEVER: " + defaultTtl);
        this.ticker = ticker;
        this.expiryOrigin = ticker.read();
        this.defaultTtl = ttl;
    }

    // Original (since JDK1.2) Map methods

    /**
     * {@inheritDoc}
     *
     * <p>May count expired entries that are not removed yet. Like every
     * read, it runs only the lock-free part of due maintenance, so that it
     * is safe inside a compute function; removal is left to writes, the
     * timekeeper and {@link #expireNow()}.
     */
    public int size() {
        drainIfDue();
        long n = sumCount();
        return ((n < 0L) ? 0 :
                (n > (long)Integer.MAX_VALUE) ? Integer.MAX_VALUE :
                (int)n);
    }

    /**
     * {@inheritDoc}
     *
     * <p>May return false while only expired entries remain (see
     * {@link #size()}).
     */
    public boolean isEmpty() {
        drainIfDue();
        return sumCount() <= 0L; // ignore transient negative values
    }

    /**
     * Returns the value to which the specified key is mapped,
     * or {@code null} if this map contains no mapping for the key.
     *
     * <p>More formally, if this map contains a mapping from a key
     * {@code k} to a value {@code v} such that {@code key.equals(k)},
     * then this method returns {@code v}; otherwise it returns
     * {@code null}.  (There can be at most one such mapping.)
     *
     * @throws NullPointerException if the specified key is null
     */
    public V get(Object key) {
        Node<K,V>[] tab; Node<K,V> e, p; int n, eh; K ek;
        int h = spread(key.hashCode());
        if ((tab = table) != null && (n = tab.length) > 0 &&
            (e = tabAt(tab, (n - 1) & h)) != null) {
            if ((eh = e.hash) == h) {
                if ((ek = e.key) == key || (ek != null && key.equals(ek)))
                    return liveValue(e);
            }
            else if (eh < 0)
                return (p = e.find(h, key)) != null ? liveValue(p) : null;
            while ((e = e.next) != null) {
                if (e.hash == h &&
                    ((ek = e.key) == key || (ek != null && key.equals(ek))))
                    return liveValue(e);
            }
        }
        return null;
    }

    /**
     * Returns p's value, or null if p has expired. Reads the value
     * before the deadline (writers store the deadline first), and reads
     * the clock only for entries that have a deadline. A read racing with
     * a write to the same key may return the value being replaced.
     *
     * Kept under 35 bytes of bytecode (HotSpot's MaxInlineSize), so that
     * it is inlined even at call sites the JIT does not consider hot, such
     * as the walk along a collision chain: at 48 bytes it was not, and plain
     * reads and misses were 8-9 % slower. The timed part is a separate
     * method for that reason.
     *
     * A map that never had a TTL (no index) skips even the type check: at
     * 1M entries, where every lookup waits on cache misses, that check made
     * containsKey 15-20 % slower than the JDK map. Skipping it is safe: the
     * index is created before the first TimedNode is stored (newWriteOp,
     * readObject) and never removed, and both index and the node links are
     * volatile, so a reader that sees a TimedNode also sees the index.
     */
    private V liveValue(Node<K,V> p) {
        V v = p.val;                // acquire
        return (index == null || !(p instanceof TimedNode)) ? v
            : timedValue((TimedNode<K,V>)p, v);
    }

    /** liveValue for a node that may have a deadline: v, or null if expired. */
    private V timedValue(TimedNode<K,V> t, V v) {
        int d = t.deadline;         // plain; at least as new as v
        return (d == 0 || !expiredOnRead(d)) ? v : null;
    }

    /**
     * Read-path expiry check. An expired hit already paid for the clock
     * read, so it also offers the lock-free part of maintenance
     * (drainOnRead, design §9.1).
     */
    private boolean expiredOnRead(int d) {
        int nowTick = tickForRead();
        if (nowTick < d)
            return false;
        ExpiryIndex<K,V> x;
        if ((x = index) != null)
            drainOnRead(x, nowTick);
        return true;
    }

    /**
     * Tests if the specified object is a key in this table.
     *
     * @param  key possible key
     * @return {@code true} if and only if the specified object
     *         is a key in this table, as determined by the
     *         {@code equals} method; {@code false} otherwise
     * @throws NullPointerException if the specified key is null
     */
    public boolean containsKey(Object key) {
        return get(key) != null;
    }

    /**
     * Returns {@code true} if this map maps one or more keys to the
     * specified value. Note: This method may require a full traversal
     * of the map, and is much slower than method {@code containsKey}.
     *
     * @param value value whose presence in this map is to be tested
     * @return {@code true} if this map maps one or more keys to the
     *         specified value
     * @throws NullPointerException if the specified value is null
     */
    public boolean containsValue(Object value) {
        if (value == null)
            throw new NullPointerException();
        Node<K,V>[] t;
        if ((t = table) != null) {
            Traverser<K,V> it = withTick(new Traverser<K,V>(t, t.length, 0, t.length));
            for (Node<K,V> p; (p = it.advance()) != null; ) {
                V v;
                if ((v = p.val) == value || (v != null && value.equals(v)))
                    return true;
            }
        }
        return false;
    }

    /**
     * Maps the specified key to the specified value in this table.
     * Neither the key nor the value can be null.
     *
     * <p>The value can be retrieved by calling the {@code get} method
     * with a key that is equal to the original key.
     *
     * @param key key with which the specified value is to be associated
     * @param value value to be associated with the specified key
     * @return the previous value associated with {@code key}, or
     *         {@code null} if there was no mapping for {@code key}
     * @throws NullPointerException if the specified key or value is null
     */
    public V put(K key, V value) {
        return putVal(key, value, false);
    }

    /**
     * Implementation for put and putIfAbsent. While the map has no TTLs
     * (default "never" and no expiry index), no listeners and no maximum
     * size, this is the unmodified JDK
     * code, so unused expiry costs nothing; otherwise, or if it meets a
     * node with a deadline (a race with a first TTL write), it uses the
     * timed version below. It backs out before changing anything.
     */
    final V putVal(K key, V value, boolean onlyIfAbsent) {
        if (defaultTtl != TTL_NEVER || index != null || listeners != null || maxSize != 0L)
            return putVal(key, value, onlyIfAbsent, TTL_DEFAULT);
        if (key == null || value == null) throw new NullPointerException();
        int hash = spread(key.hashCode());
        int binCount = 0;
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh; K fk; V fv;
            if (tab == null || (n = tab.length) == 0)
                tab = initTable();
            else if ((f = tabAt(tab, i = (n - 1) & hash)) == null) {
                if (casTabAt(tab, i, null, new Node<K,V>(hash, key, value)))
                    break;                   // no lock when adding to empty bin
            }
            else if ((fh = f.hash) == MOVED)
                tab = helpTransfer(tab, f);
            else if (onlyIfAbsent // check first node without acquiring lock
                     && fh == hash
                     && ((fk = f.key) == key || (fk != null && key.equals(fk)))
                     && (fv = f.val) != null
                     && deadlineOf(f) == 0)
                return fv;
            else {
                V oldVal = null;
                boolean timed = false;
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        if (fh >= 0) {
                            binCount = 1;
                            for (Node<K,V> e = f;; ++binCount) {
                                K ek;
                                if (e.hash == hash &&
                                    ((ek = e.key) == key ||
                                     (ek != null && key.equals(ek)))) {
                                    if (deadlineOf(e) != 0)
                                        timed = true;
                                    else {
                                        oldVal = e.val;
                                        if (!onlyIfAbsent)
                                            e.val = value;
                                    }
                                    break;
                                }
                                Node<K,V> pred = e;
                                if ((e = e.next) == null) {
                                    pred.next = new Node<K,V>(hash, key, value);
                                    break;
                                }
                            }
                        }
                        else if (f instanceof TreeBin) {
                            Node<K,V> p;
                            binCount = 2;
                            if ((p = ((TreeBin<K,V>)f).putTreeVal(hash, key,
                                                           value)) != null) {
                                if (deadlineOf(p) != 0)
                                    timed = true;
                                else {
                                    oldVal = p.val;
                                    if (!onlyIfAbsent)
                                        p.val = value;
                                }
                            }
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                    }
                }
                if (binCount != 0) {
                    if (timed)
                        return putVal(key, value, onlyIfAbsent, TTL_DEFAULT);
                    if (binCount >= TREEIFY_THRESHOLD)
                        treeifyBin(tab, i);
                    if (oldVal != null)
                        return oldVal;
                    break;
                }
            }
        }
        addCount(1L, binCount);
        return null;
    }

    /**
     * Implementation for put and putIfAbsent with a TTL code. An expired
     * entry found under the bin lock counts as absent: its node is
     * reused for the new value (size unchanged) and counted as expired.
     */
    final V putVal(K key, V value, boolean onlyIfAbsent, long ttlCode) {
        return putVal(key, value, onlyIfAbsent, ttlCode, false);
    }

    /**
     * putIfAbsent for the key set view's add: true only if the key was
     * absent AND an entry was stored. A plain putVal returns null both for
     * an insert and for one dropped by maxSize; Set.add must not report a
     * dropped key as added.
     */
    final boolean addIfAbsent(K key, V value) {
        return (maxSize == 0L) ? putVal(key, value, true) == null
            : putVal(key, value, true, TTL_DEFAULT, true) == null;
    }

    /**
     * put for the entry set view's add: true only if the key was absent
     * AND the entry was stored (a put dropped by maxSize also returns null).
     */
    final boolean putReportingAdded(K key, V value) {
        return (maxSize == 0L) ? putVal(key, value, false) == null
            : putVal(key, value, false, TTL_DEFAULT, true) == null;
    }

    /**
     * Returned instead of null by putVal(..., reportRejected = true) when
     * atMaxSize() dropped the insert. Only compared by reference, never
     * handed to callers outside this class.
     */
    static final Object REJECTED = new Object();

    /**
     * As putVal(key, value, onlyIfAbsent, ttlCode); with reportRejected, an
     * insert dropped because the map is full returns REJECTED instead of
     * null, so that a caller that must tell "added" from "dropped" (the
     * key set view's add) can.
     */
    @SuppressWarnings("unchecked")
    final V putVal(K key, V value, boolean onlyIfAbsent, long ttlCode,
                   boolean reportRejected) {
        if (key == null || value == null) throw new NullPointerException();
        if (ttlCode == TTL_EXPIRED)       // already-past TTL: never inserts (design §7.2)
            return onlyIfAbsent ? get(key) : removeExpiredReturning(key);
        int hash = spread(key.hashCode());
        WriteOp op = beginWrite(key, ttlCode);
        int dl = newDeadline(op);
        Node<K,V> written = null;
        int expiredFound = 0;
        int binCount = 0;
        boolean rejected = false;          // the map was full (maxSize)
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh; K fk; V fv;
            if (tab == null || (n = tab.length) == 0)
                tab = initTable();
            else if ((f = tabAt(tab, i = (n - 1) & hash)) == null) {
                if (atMaxSize()) {
                    rejected = true;
                    break;
                }
                Node<K,V> x = newNode(hash, key, value, dl);
                if (insertIntoEmptyBin(tab, i, x, op)) {
                    written = x;
                    break;                   // no bin lock when adding to empty bin
                }
            }
            else if ((fh = f.hash) == MOVED)
                tab = helpTransfer(tab, f);
            else if (onlyIfAbsent // check first node without acquiring lock
                     && fh == hash
                     && ((fk = f.key) == key || (fk != null && key.equals(fk)))
                     && (fv = f.val) != null
                     && !expired(op, f)) {
                afterWrite(op, null, 0);
                return fv;
            }
            else {
                V oldVal = null;
                boolean reused = false;
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        Node<K,V> p = null, pp = null;   // the key's node and its predecessor
                        if (fh >= 0) {
                            binCount = 1;
                            for (Node<K,V> e = f, pred = null;; ++binCount) {
                                K ek;
                                if (e.hash == hash &&
                                    ((ek = e.key) == key ||
                                     (ek != null && key.equals(ek)))) {
                                    p = e;
                                    pp = pred;
                                    break;
                                }
                                pred = e;
                                if ((e = e.next) == null) {
                                    if (atMaxSize())
                                        rejected = true;
                                    else {
                                        pred.next = written = newNode(hash, key, value, dl);
                                        onWrite(op, INS, null, value);
                                    }
                                    break;
                                }
                            }
                        }
                        else if (f instanceof TreeBin) {
                            TreeBin<K,V> t = (TreeBin<K,V>)f;
                            TreeNode<K,V> r;
                            binCount = 2;
                            if (atMaxSize() &&
                                ((r = t.root) == null || r.findTreeNode(hash, key, null) == null))
                                rejected = true;    // absent and no room
                            else if ((p = t.putTreeVal(hash, key, value, dl)) == null) {
                                written = t.first;
                                onWrite(op, INS, null, value);
                            }
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                        if (p != null) {
                            V pv = p.val;
                            if (expired(op, p)) {         // absent: reuse the node (a TimedNode)
                                reused = true;
                                expiredFound = 1;
                                onExpired(op, pv);
                                onWrite(op, INS, null, value);   // events before store()
                                written = store(tab, i, pp, p, value, dl, op);
                            }
                            else {
                                oldVal = pv;
                                if (!onlyIfAbsent) {
                                    onWrite(op, UPD, pv, value); // events before store()
                                    written = store(tab, i, pp, p, value,
                                                    updatedDeadline(op, deadlineOf(p)), op);
                                }
                            }
                        }
                        lockedHook(op);
                    }
                }
                if (binCount != 0) {
                    if (binCount >= TREEIFY_THRESHOLD)
                        treeifyBin(tab, i);
                    if (oldVal != null || reused) {
                        afterWrite(op, written, expiredFound);
                        return oldVal;
                    }
                    break;
                }
            }
        }
        if (rejected) {
            afterRejectedWrite(op, null, 0, key, value);
            return reportRejected ? (V)REJECTED : null;
        }
        addCount(1L, binCount);
        afterWrite(op, written, 0);
        return null;
    }

    /**
     * put with an already-past TTL: removes a live entry (counted as
     * expired) and returns its value.
     */
    private V removeExpiredReturning(Object key) {
        V old = replaceNode(key, null, null, TTL_DEFAULT, true);
        if (old != null)
            countExpired();
        return old;
    }

    /** Counts one entry removed by an already-past TTL. */
    private void countExpired() {
        ensureIndex().expired.increment();
    }

    /* ---------------- Maximum size (design §10.9) -------------- */

    /**
     * True if a write that would add an entry must be dropped. Reads the
     * striped size counter without locking, and that sum is not a
     * snapshot: concurrent inserts can each see room and together
     * overshoot by a few entries per writing thread (measured: 1-6 over
     * 20,000 with 8 writers, design §10.9). Called only where a new node is about to be created
     * (never for updates, nor for reusing an expired entry's node, which
     * does not change the size), and only reached by maps with a limit:
     * the others stay on the JDK fast path.
     */
    private boolean atMaxSize() {
        long m = maxSize;
        if (m <= 0L)
            return false;
        if (sizeSeen + MAX_SIZE_SLACK < m) {    // far below the limit: no sum
            if ((ThreadLocalRandom.current().nextInt() & (MAX_SIZE_SAMPLE - 1)) == 0)
                sizeSeen = sumCount();
            return false;
        }
        long s = sumCount();
        if (s + MAX_SIZE_SLACK < m)
            sizeSeen = s;                       // far again (removals, expiry)
        return s >= m;
    }

    /**
     * atMaxSize sums the size counter only within this many entries of
     * the limit. Summing reads every counter cell, each written by another
     * thread: done on every insert it made bounded inserts 2-3x slower.
     * Farther away it trusts sizeSeen, refreshed by one insert in
     * MAX_SIZE_SAMPLE (each thread's own random choice). sizeSeen can only
     * be too low by the inserts since its refresh, and more than
     * MAX_SIZE_SLACK of those happen first with probability about
     * (1 - 1/64)^4096, e^-64. Too high (after removals) only means summing.
     */
    static final long MAX_SIZE_SLACK = 4096L;
    static final int MAX_SIZE_SAMPLE = 64;      // a power of two

    /**
     * Reports an insert dropped by atMaxSize(): counts it and calls
     * rejectItem with an INSERTED event of cause MAP_FULL on every
     * registration for key, in any delivery mode, on this thread, after
     * the bin lock (the write's maintenance has already run). value is
     * the value that was not stored, or null if it was never computed
     * (computeIfAbsent does not call its function when the map is full).
     * Returns null, which the caller returns: the write is silent.
     */
    private V rejectInsert(K key, V value) {
        java.util.concurrent.atomic.LongAdder r;
        if ((r = rejectedInserts) == null) {
            U.compareAndSetReference(this, REJECTEDINSERTS, null,
                                     new java.util.concurrent.atomic.LongAdder());
            r = rejectedInserts;
        }
        r.increment();
        ListenerSupport ls = listeners;
        ListenerSupport.Registration[] regs;
        if (ls != null && (regs = ls.match(key)).length != 0) {
            MapEvent<K,V> e = new MapEvent<K,V>(this, INS, key, null, value,
                                                MapEvent.Cause.MAP_FULL);
            Throwable failure = null;
            for (ListenerSupport.Registration reg : regs)
                failure = ListenerSupport.first(failure, ListenerSupport.reject(reg, e));
            if (failure != null)
                rethrowListenerFailure(failure);
        }
        return null;
    }

    /**
     * Sets the maximum size: a write that would add an entry while the
     * map holds at least {@code maxSize} entries is dropped. It returns as
     * if the key had been absent ({@code put} returns null), stores
     * nothing, and calls {@link MapListener#rejectItem} with an event of
     * cause {@link MapEvent.Cause#MAP_FULL}. Updates of existing keys,
     * removals and writes that replace an expired entry always proceed.
     * Nothing is evicted. The limit is approximate: concurrent inserts
     * can overshoot it by a few entries per writing thread. Lowering
     * it below the current size removes nothing; inserts are dropped
     * until enough entries are removed or expire.
     *
     * @param maxSize the maximum number of entries, or 0 for no limit
     * @throws IllegalArgumentException if maxSize is negative
     */
    public void setMaxSize(long maxSize) {
        if (maxSize < 0L)
            throw new IllegalArgumentException("maxSize < 0: " + maxSize);
        sizeSeen = sumCount();              // the map may already be near or above it
        this.maxSize = maxSize;
    }

    /** The maximum size, or 0 if there is none. */
    public long maxSize() {
        return maxSize;
    }

    /** Inserts dropped because the map was at its maximum size. */
    public long rejectedInsertCount() {
        java.util.concurrent.atomic.LongAdder r = rejectedInserts;
        return (r == null) ? 0L : r.sum();
    }

    /**
     * Copies all of the mappings from the specified map to this one.
     * These mappings replace any mappings that this map had for any of the
     * keys currently in the specified map.
     *
     * @param m mappings to be stored in this map
     */
    public void putAll(Map<? extends K, ? extends V> m) {
        if (table != null) {
            tryPresize(size() + m.size());
        }
        for (Entry<? extends K, ? extends V> e : m.entrySet())
            putVal(e.getKey(), e.getValue(), false);
    }

    /**
     * Removes the key (and its corresponding value) from this map.
     * This method does nothing if the key is not in the map.
     *
     * @param  key the key that needs to be removed
     * @return the previous value associated with {@code key}, or
     *         {@code null} if there was no mapping for {@code key}
     * @throws NullPointerException if the specified key is null
     */
    public V remove(Object key) {
        return replaceNode(key, null, null);
    }

    /**
     * Implementation for the four public remove/replace methods:
     * Replaces node value with v, conditional upon match of cv if
     * non-null.  If resulting value is null, delete.
     */
    final V replaceNode(Object key, V value, Object cv) {
        // untimed fast path: unmodified JDK code, as for putVal
        if (index != null || listeners != null ||
            (value != null && defaultTtl != TTL_NEVER))
            return replaceNode(key, value, cv, TTL_DEFAULT);
        int hash = spread(key.hashCode());
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh;
            if (tab == null || (n = tab.length) == 0 ||
                (f = tabAt(tab, i = (n - 1) & hash)) == null)
                break;
            else if ((fh = f.hash) == MOVED)
                tab = helpTransfer(tab, f);
            else {
                V oldVal = null;
                boolean validated = false, timed = false;
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        if (fh >= 0) {
                            validated = true;
                            for (Node<K,V> e = f, pred = null;;) {
                                K ek;
                                if (e.hash == hash &&
                                    ((ek = e.key) == key ||
                                     (ek != null && key.equals(ek)))) {
                                    V ev = e.val;
                                    if (deadlineOf(e) != 0)
                                        timed = true;
                                    else if (cv == null || cv == ev ||
                                        (ev != null && cv.equals(ev))) {
                                        oldVal = ev;
                                        if (value != null)
                                            e.val = value;
                                        else if (pred != null)
                                            pred.next = e.next;
                                        else
                                            setTabAt(tab, i, e.next);
                                    }
                                    break;
                                }
                                pred = e;
                                if ((e = e.next) == null)
                                    break;
                            }
                        }
                        else if (f instanceof TreeBin) {
                            validated = true;
                            TreeBin<K,V> t = (TreeBin<K,V>)f;
                            TreeNode<K,V> r, p;
                            if ((r = t.root) != null &&
                                (p = r.findTreeNode(hash, key, null)) != null) {
                                V pv = p.val;
                                if (deadlineOf(p) != 0)
                                    timed = true;
                                else if (cv == null || cv == pv ||
                                    (pv != null && cv.equals(pv))) {
                                    oldVal = pv;
                                    if (value != null)
                                        p.val = value;
                                    else if (t.removeTreeNode(p))
                                        setTabAt(tab, i, untreeify(t.first));
                                }
                            }
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                    }
                }
                if (validated) {
                    if (timed)
                        return replaceNode(key, value, cv, TTL_DEFAULT);
                    if (oldVal != null) {
                        if (value == null)
                            addCount(-1L, -1);
                        return oldVal;
                    }
                    break;
                }
            }
        }
        return null;
    }

    /**
     * replaceNode with a TTL code for a replaced value. A matching entry
     * that has expired counts as absent: it is unlinked (counted as
     * expired) and the operation does nothing else. A replacement with
     * an already-past TTL removes the entry instead.
     */
    final V replaceNode(Object key, V value, Object cv, long ttlCode) {
        return replaceNode(key, value, cv, ttlCode, false);
    }

    /**
     * replaceNode with a TTL code for a replaced value. A matching entry
     * that has expired counts as absent: it is unlinked (counted as
     * expired) and the operation does nothing else. A replacement with
     * an already-past TTL removes the entry instead. asExpiry reports a
     * removal as DELETED(EXPIRED) (already-past TTLs, design §10.2).
     */
    final V replaceNode(Object key, V value, Object cv, long ttlCode,
                        boolean asExpiry) {
        if (value != null && ttlCode == TTL_EXPIRED) {
            // conditional or unconditional replace with a past TTL: remove
            V old = replaceNode(key, null, cv, TTL_DEFAULT, true);
            if (old != null)
                countExpired();
            return old;
        }
        int hash = spread(key.hashCode());
        WriteOp op = beginWrite(key, value == null ? TTL_KEEP : ttlCode);
        Node<K,V> written = null;
        int expiredFound = 0;
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh;
            if (tab == null || (n = tab.length) == 0 ||
                (f = tabAt(tab, i = (n - 1) & hash)) == null)
                break;
            else if ((fh = f.hash) == MOVED)
                tab = helpTransfer(tab, f);
            else {
                V oldVal = null;
                boolean validated = false;
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        if (fh >= 0) {
                            validated = true;
                            for (Node<K,V> e = f, pred = null;;) {
                                K ek;
                                if (e.hash == hash &&
                                    ((ek = e.key) == key ||
                                     (ek != null && key.equals(ek)))) {
                                    V ev = e.val;
                                    if (expired(op, e)) {      // absent: just unlink
                                        expiredFound = 1;
                                        onExpired(op, ev);
                                        if (pred != null)
                                            pred.next = e.next;
                                        else
                                            unlinkHead(tab, i, e.next, op);
                                    }
                                    else if (cv == null || cv == ev ||
                                        (ev != null && cv.equals(ev))) {
                                        oldVal = ev;
                                        if (value != null) {
                                            onWrite(op, UPD, ev, value);  // events before store()
                                            written = store(tab, i, pred, e, value,
                                                            updatedDeadline(op, deadlineOf(e)), op);
                                        }
                                        else {
                                            if (asExpiry)
                                                onExpired(op, ev);
                                            else
                                                onWrite(op, DEL, ev, null);
                                            if (pred != null)
                                                pred.next = e.next;
                                            else
                                                unlinkHead(tab, i, e.next, op);
                                        }
                                    }
                                    break;
                                }
                                pred = e;
                                if ((e = e.next) == null)
                                    break;
                            }
                        }
                        else if (f instanceof TreeBin) {
                            validated = true;
                            TreeBin<K,V> t = (TreeBin<K,V>)f;
                            TreeNode<K,V> r, p;
                            if ((r = t.root) != null &&
                                (p = r.findTreeNode(hash, key, null)) != null) {
                                V pv = p.val;
                                if (expired(op, p)) {
                                    expiredFound = 1;
                                    onExpired(op, pv);
                                    if (t.removeTreeNode(p))
                                        unlinkHead(tab, i, untreeify(t.first), op);
                                }
                                else if (cv == null || cv == pv ||
                                    (pv != null && cv.equals(pv))) {
                                    oldVal = pv;
                                    if (value != null) {
                                        setDeadline(p, updatedDeadline(op, deadlineOf(p)));
                                        p.val = value;
                                        written = p;
                                        onWrite(op, UPD, pv, value);
                                    }
                                    else {
                                        if (asExpiry)
                                            onExpired(op, pv);
                                        else
                                            onWrite(op, DEL, pv, null);
                                        if (t.removeTreeNode(p))
                                            unlinkHead(tab, i, untreeify(t.first), op);
                                    }
                                }
                            }
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                        lockedHook(op);
                    }
                }
                if (validated) {
                    if (expiredFound != 0)
                        addCount(-1L, -1);
                    if (oldVal != null) {
                        if (value == null)
                            addCount(-1L, -1);
                        afterWrite(op, written, expiredFound);
                        return oldVal;
                    }
                    break;
                }
            }
        }
        afterWrite(op, written, expiredFound);
        return null;
    }

    /**
     * Removes all of the mappings from this map. What listeners receive
     * is set by {@link #setClearEvents}: nothing (the default), one
     * {@code entryDeleted} per removed entry, or one
     * {@link MapListener#entriesCleared} call.
     */
    public void clear() {
        ListenerSupport ls = listeners;
        ClearEvents mode = clearEvents;
        if (ls != null && mode == ClearEvents.PER_ENTRY) {
            clearReportingEach(ls);
            return;
        }
        clearSilently();
        if (ls != null && mode == ClearEvents.CLEARED)
            fireCleared(ls);
    }

    /** The JDK clear(). */
    private void clearSilently() {
        long delta = 0L; // negative number of deletions
        int i = 0;
        Node<K,V>[] tab = table;
        while (tab != null && i < tab.length) {
            int fh;
            Node<K,V> f = tabAt(tab, i);
            if (f == null)
                ++i;
            else if ((fh = f.hash) == MOVED) {
                tab = helpTransfer(tab, f);
                i = 0; // restart
            }
            else {
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        Node<K,V> p = (fh >= 0 ? f :
                                       (f instanceof TreeBin) ?
                                       ((TreeBin<K,V>)f).first : null);
                        while (p != null) {
                            --delta;
                            p = p.next;
                        }
                        setTabAt(tab, i++, null);
                    }
                }
            }
        }
        if (delta != 0L)
            addCount(delta, -1);
    }

    /**
     * clear() with ClearEvents.PER_ENTRY: one DELETED per entry, EXPLICIT
     * for live entries and EXPIRED for entries that had already expired.
     * Events of a bin are collected under its lock (modes A/D see them
     * there) and delivered to mode B after it is released.
     */
    private void clearReportingEach(ListenerSupport ls) {
        int nowTick = readTick();
        long delta = 0L;
        Throwable failure = null;
        int i = 0;
        Node<K,V>[] tab = table;
        java.util.ArrayList<WriteOp> ops = new java.util.ArrayList<>();
        while (tab != null && i < tab.length) {
            int fh;
            Node<K,V> f = tabAt(tab, i);
            if (f == null)
                ++i;
            else if ((fh = f.hash) == MOVED) {
                tab = helpTransfer(tab, f);
                i = 0; // restart
            }
            else {
                ops.clear();
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        Node<K,V> p = (fh >= 0 ? f :
                                       (f instanceof TreeBin) ?
                                       ((TreeBin<K,V>)f).first : null);
                        while (p != null) {
                            --delta;
                            WriteOp op = new WriteOp();
                            op.ls = ls;
                            op.key = p.key;
                            if (expiredAt(deadlineOf(p), nowTick))
                                op.expiredOld = p.val;
                            else
                                onWrite(op, DEL, p.val, null);
                            ops.add(op);
                            p = p.next;
                        }
                        for (WriteOp op : ops)      // before the head changes
                            lockedHook(op);
                        setTabAt(tab, i++, null);
                    }
                }
                for (WriteOp op : ops) {
                    fireAfter(op);
                    if (op.failure != null)
                        failure = ListenerSupport.first(failure, op.failure);
                }
            }
        }
        if (delta != 0L)
            addCount(delta, -1);
        if (failure != null)                // every bin cleared and counted: report it
            rethrowListenerFailure(failure);
    }

    /** ClearEvents.CLEARED: one entriesCleared call per listener. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private void fireCleared(ListenerSupport ls) {
        Throwable failure = null;
        for (ListenerSupport.Registration r : ls.everyone()) {
            try {
                ((MapListener)r.listener).entriesCleared(this);
            } catch (RuntimeException ex) {
                ListenerSupport.LOG.log(System.Logger.Level.WARNING,
                    "MapListener " + r.listener + " failed in entriesCleared", ex);
            } catch (Error err) {           // the other listeners are still told
                failure = ListenerSupport.first(failure, err);
            }
        }
        if (failure != null)
            rethrowListenerFailure(failure);
    }

    // ---------------- Listener registration (design §10)

    /**
     * Registers a listener for every entry, with standard events (old and
     * new values) delivered on the writing thread after the bin lock is
     * released ({@link Delivery#SYNC_AFTER_LOCK}, decisions D5 and D7).
     * Registering the same listener again replaces its options. Writes
     * that started before registration may not be reported.
     *
     * @throws NullPointerException if listener is null
     */
    public void addMapListener(MapListener<? super K, ? super V> listener) {
        addMapListener(listener, false, Delivery.SYNC_AFTER_LOCK);
    }

    /**
     * Registers a listener for every entry.
     *
     * @param lite true to receive events without old and new values
     * @param delivery when and where the listener runs
     * @throws NullPointerException if listener or delivery is null
     * @throws IllegalStateException for {@link Delivery#ASYNC} on a map
     *         that has no event dispatcher (not created by a CacheFactory,
     *         or its factory is closed)
     */
    public void addMapListener(MapListener<? super K, ? super V> listener,
                               boolean lite, Delivery delivery) {
        register(null, listener, lite, delivery);
    }

    /**
     * Registers a listener for one key, with standard events and
     * {@link Delivery#SYNC_AFTER_LOCK}.
     *
     * @throws NullPointerException if listener or key is null
     */
    public void addKeyListener(MapListener<? super K, ? super V> listener, K key) {
        addKeyListener(listener, key, false, Delivery.SYNC_AFTER_LOCK);
    }

    /**
     * Registers a listener for one key.
     *
     * @throws NullPointerException if any argument is null
     * @throws IllegalStateException as for {@link #addMapListener(MapListener, boolean, Delivery)}
     */
    public void addKeyListener(MapListener<? super K, ? super V> listener, K key,
                               boolean lite, Delivery delivery) {
        if (key == null)
            throw new NullPointerException();
        register(key, listener, lite, delivery);
    }

    /** Removes an all-entries registration of listener, if present. */
    public void removeMapListener(MapListener<? super K, ? super V> listener) {
        unregister(null, listener);
    }

    /** Removes listener's registration for key, if present. */
    public void removeKeyListener(MapListener<? super K, ? super V> listener, K key) {
        if (key == null)
            throw new NullPointerException();
        unregister(key, listener);
    }

    /** Sets what clear() reports to listeners (decision D6); default NONE. */
    public void setClearEvents(ClearEvents mode) {
        if (mode == null)
            throw new NullPointerException();
        clearEvents = mode;
    }

    /** What clear() reports to listeners. */
    public ClearEvents getClearEvents() {
        return clearEvents;
    }

    private void register(Object key, MapListener<?,?> l, boolean lite, Delivery d) {
        if (l == null || d == null)
            throw new NullPointerException();
        EventDispatcher ed0;
        if (d == Delivery.ASYNC && (ed0 = dispatcher) != null && ed0.isStopped())
            throw new IllegalStateException("the CacheFactory is closed");
        if (d == Delivery.ASYNC && dispatcher == null) {
            CacheHooks h = hooks;
            EventDispatcher ed = (h == null) ? null : h.eventDispatcher();
            if (ed == null)
                throw new IllegalStateException(h == null
                    ? "Delivery.ASYNC needs an event dispatcher; create the map with a CacheFactory"
                    : "the CacheFactory is closed");
            synchronized (h) {                 // factory-wide, rare
                if (dispatcher == null) {
                    rejectedEvents = new java.util.concurrent.atomic.LongAdder();
                    dispatcher = ed;            // volatile: publishes rejectedEvents
                }
            }
        }
        ListenerSupport.Registration reg = new ListenerSupport.Registration(l, lite, d);
        for (;;) {
            ListenerSupport cur = listeners;
            ListenerSupport next = (cur == null ? ListenerSupport.EMPTY : cur).with(key, reg);
            if (U.compareAndSetReference(this, LISTENERS, cur, next))
                return;
        }
    }

    private void unregister(Object key, MapListener<?,?> l) {
        for (;;) {
            ListenerSupport cur = listeners;
            if (cur == null)
                return;
            ListenerSupport next = cur.without(key, l);
            if (next == cur)
                return;
            if (U.compareAndSetReference(this, LISTENERS, cur, next.isEmpty() ? null : next))
                return;
        }
    }

    /**
     * Returns a {@link Set} view of the keys contained in this map.
     * The set is backed by the map, so changes to the map are
     * reflected in the set, and vice-versa. The set supports element
     * removal, which removes the corresponding mapping from this map,
     * via the {@code Iterator.remove}, {@code Set.remove},
     * {@code removeAll}, {@code retainAll}, and {@code clear}
     * operations.  It does not support the {@code add} or
     * {@code addAll} operations.
     *
     * <p>The view's iterators and spliterators are
     * <a href="package-summary.html#Weakly"><i>weakly consistent</i></a>.
     *
     * <p>The view's {@code spliterator} reports {@link Spliterator#CONCURRENT},
     * {@link Spliterator#DISTINCT}, and {@link Spliterator#NONNULL}.
     *
     * @return the set view
     */
    public KeySetView<K,V> keySet() {
        KeySetView<K,V> ks;
        if ((ks = keySet) != null) return ks;
        return keySet = new KeySetView<K,V>(this, null);
    }

    /**
     * Returns a {@link Collection} view of the values contained in this map.
     * The collection is backed by the map, so changes to the map are
     * reflected in the collection, and vice-versa.  The collection
     * supports element removal, which removes the corresponding
     * mapping from this map, via the {@code Iterator.remove},
     * {@code Collection.remove}, {@code removeAll},
     * {@code retainAll}, and {@code clear} operations.  It does not
     * support the {@code add} or {@code addAll} operations.
     *
     * <p>The view's iterators and spliterators are
     * <a href="package-summary.html#Weakly"><i>weakly consistent</i></a>.
     *
     * <p>The view's {@code spliterator} reports {@link Spliterator#CONCURRENT}
     * and {@link Spliterator#NONNULL}.
     *
     * @return the collection view
     */
    public Collection<V> values() {
        ValuesView<K,V> vs;
        if ((vs = values) != null) return vs;
        return values = new ValuesView<K,V>(this);
    }

    /**
     * Returns a {@link Set} view of the mappings contained in this map.
     * The set is backed by the map, so changes to the map are
     * reflected in the set, and vice-versa.  The set supports element
     * removal, which removes the corresponding mapping from the map,
     * via the {@code Iterator.remove}, {@code Set.remove},
     * {@code removeAll}, {@code retainAll}, and {@code clear}
     * operations.
     *
     * <p>The view's iterators and spliterators are
     * <a href="package-summary.html#Weakly"><i>weakly consistent</i></a>.
     *
     * <p>The view's {@code spliterator} reports {@link Spliterator#CONCURRENT},
     * {@link Spliterator#DISTINCT}, and {@link Spliterator#NONNULL}.
     *
     * @return the set view
     */
    public Set<Entry<K,V>> entrySet() {
        EntrySetView<K,V> es;
        if ((es = entrySet) != null) return es;
        return entrySet = new EntrySetView<K,V>(this);
    }

    /**
     * Returns the hash code value for this {@link Map}, i.e.,
     * the sum of, for each key-value pair in the map,
     * {@code key.hashCode() ^ value.hashCode()}.
     *
     * @return the hash code value for this map
     */
    public int hashCode() {
        int h = 0;
        Node<K,V>[] t;
        if ((t = table) != null) {
            Traverser<K,V> it = withTick(new Traverser<K,V>(t, t.length, 0, t.length));
            for (Node<K,V> p; (p = it.advance()) != null; )
                h += p.key.hashCode() ^ p.val.hashCode();
        }
        return h;
    }

    /**
     * Returns a string representation of this map.  The string
     * representation consists of a list of key-value mappings (in no
     * particular order) enclosed in braces ("{@code {}}").  Adjacent
     * mappings are separated by the characters {@code ", "} (comma
     * and space).  Each key-value mapping is rendered as the key
     * followed by an equals sign ("{@code =}") followed by the
     * associated value.
     *
     * @return a string representation of this map
     */
    public String toString() {
        Node<K,V>[] t;
        int f = (t = table) == null ? 0 : t.length;
        Traverser<K,V> it = withTick(new Traverser<K,V>(t, f, 0, f));
        StringBuilder sb = new StringBuilder();
        sb.append('{');
        Node<K,V> p;
        if ((p = it.advance()) != null) {
            for (;;) {
                K k = p.key;
                V v = p.val;
                sb.append(k == this ? "(this Map)" : k);
                sb.append('=');
                sb.append(v == this ? "(this Map)" : v);
                if ((p = it.advance()) == null)
                    break;
                sb.append(',').append(' ');
            }
        }
        return sb.append('}').toString();
    }

    /**
     * Compares the specified object with this map for equality.
     * Returns {@code true} if the given object is a map with the same
     * mappings as this map.  This operation may return misleading
     * results if either map is concurrently modified during execution
     * of this method.
     *
     * @param o object to be compared for equality with this map
     * @return {@code true} if the specified object is equal to this map
     */
    public boolean equals(Object o) {
        if (o != this) {
            if (!(o instanceof Map))
                return false;
            Map<?,?> m = (Map<?,?>) o;
            Node<K,V>[] t;
            int f = (t = table) == null ? 0 : t.length;
            Traverser<K,V> it = withTick(new Traverser<K,V>(t, f, 0, f));
            for (Node<K,V> p; (p = it.advance()) != null; ) {
                V val = p.val;
                Object v = m.get(p.key);
                if (v == null || (v != val && !v.equals(val)))
                    return false;
            }
            for (Entry<?,?> e : m.entrySet()) {
                Object mk, mv, v;
                if ((mk = e.getKey()) == null ||
                    (mv = e.getValue()) == null ||
                    (v = get(mk)) == null ||
                    (mv != v && !mv.equals(v)))
                    return false;
            }
        }
        return true;
    }

    /**
     * Stripped-down version of helper class used in previous version,
     * declared for the sake of serialization compatibility.
     */
    static class Segment<K,V> extends ReentrantLock implements Serializable {
        private static final long serialVersionUID = 2249069246763182397L;
        final float loadFactor;
        Segment(float lf) { this.loadFactor = lf; }
    }

    /**
     * Saves this map to a stream (that is, serializes it).
     *
     * @param s the stream
     * @throws java.io.IOException if an I/O error occurs
     * @serialData
     * the serialized fields, followed by the key (Object), value
     * (Object) and remaining time-to-live in nanoseconds (long, -1 for
     * never) for each live key-value mapping, followed by a null pair.
     * The key-value mappings are emitted in no particular order.
     */
    private void writeObject(java.io.ObjectOutputStream s)
        throws java.io.IOException {
        // For serialization compatibility
        // Emulate segment calculation from previous version of this class
        int sshift = 0;
        int ssize = 1;
        while (ssize < DEFAULT_CONCURRENCY_LEVEL) {
            ++sshift;
            ssize <<= 1;
        }
        int segmentShift = 32 - sshift;
        int segmentMask = ssize - 1;
        @SuppressWarnings("unchecked")
        Segment<K,V>[] segments = (Segment<K,V>[])
            new Segment<?,?>[DEFAULT_CONCURRENCY_LEVEL];
        for (int i = 0; i < segments.length; ++i)
            segments[i] = new Segment<K,V>(LOAD_FACTOR);
        java.io.ObjectOutputStream.PutField streamFields = s.putFields();
        streamFields.put("segments", segments);
        streamFields.put("segmentShift", segmentShift);
        streamFields.put("segmentMask", segmentMask);
        streamFields.put("expiryDefaultTtl", defaultTtl);
        streamFields.put("maxSize", maxSize);
        s.writeFields();

        Node<K,V>[] t;
        if ((t = table) != null) {
            long now = ticker.read();
            Traverser<K,V> it = new Traverser<K,V>(t, t.length, 0, t.length);
            it.expiryTick = (index == null) ? 0 : tickAt(now);
            for (Node<K,V> p; (p = it.advance()) != null; ) {
                int d = deadlineOf(p);
                s.writeObject(p.key);
                s.writeObject(p.val);
                // remaining TTL: ticks mean nothing in another JVM
                s.writeLong(d == 0 ? -1L : Math.max(1L, tickStart(d) - now));
            }
        }
        s.writeObject(null);
        s.writeObject(null);
    }

    /**
     * Reconstitutes this map from a stream (that is, deserializes it).
     * @param s the stream
     * @throws ClassNotFoundException if the class of a serialized object
     *         could not be found
     * @throws java.io.IOException if an I/O error occurs
     */
    private void readObject(java.io.ObjectInputStream s)
        throws java.io.IOException, ClassNotFoundException {
        /*
         * To improve performance in typical cases, we create nodes
         * while reading, then place in table once size is known.
         * However, we must also validate uniqueness and deal with
         * overpopulated bins while doing so, which requires
         * specialized versions of putVal mechanics.
         */
        sizeCtl = -1; // force exclusion for table construction
        java.io.ObjectInputStream.GetField fields = s.readFields();
        long dt = fields.get("expiryDefaultTtl", TTL_NEVER);
        maxSize = Math.max(0L, fields.get("maxSize", 0L));   // all entries are restored, even above it
        ticker = Ticker.system();         // the ticker is not serialized
        long now = ticker.read();
        expiryOrigin = now;
        defaultTtl = (dt > 0L && dt < TTL_KEEP) ? dt : TTL_NEVER;
        clearEvents = ClearEvents.NONE;   // listeners and their settings are not serialized
        drainNodeBudget = DRAIN_NODE_BUDGET;
        drainTimeBudget = DRAIN_TIME_BUDGET;
        wheelSlots = WHEEL_SLOTS;
        long size = 0L;
        boolean timed = false;
        Node<K,V> p = null;
        for (;;) {
            @SuppressWarnings("unchecked")
            K k = (K) s.readObject();
            @SuppressWarnings("unchecked")
            V v = (V) s.readObject();
            if (k != null && v != null) {
                long ttl = s.readLong();
                int d = (ttl > 0L) ? deadlineAt(ttl, now) : 0;
                Node<K,V> x = newNode(spread(k.hashCode()), k, v, d);   // a TimedNode if d != 0
                x.next = p;                 // the list of nodes read so far, as before
                p = x;
                if (d != 0)
                    timed = true;
                ++size;
            }
            else
                break;
        }
        if (size == 0L)
            sizeCtl = 0;
        else {
            long ts = (long)(1.0 + size / LOAD_FACTOR);
            int n = (ts >= (long)MAXIMUM_CAPACITY) ?
                MAXIMUM_CAPACITY : tableSizeFor((int)ts);
            @SuppressWarnings("unchecked")
            Node<K,V>[] tab = (Node<K,V>[])new Node<?,?>[n];
            int mask = n - 1;
            long added = 0L;
            while (p != null) {
                boolean insertAtFront;
                Node<K,V> next = p.next, first;
                int h = p.hash, j = h & mask;
                if ((first = tabAt(tab, j)) == null)
                    insertAtFront = true;
                else {
                    K k = p.key;
                    if (first.hash < 0) {
                        TreeBin<K,V> t = (TreeBin<K,V>)first;
                        if (t.putTreeVal(h, k, p.val, deadlineOf(p)) == null)
                            ++added;
                        insertAtFront = false;
                    }
                    else {
                        int binCount = 0;
                        insertAtFront = true;
                        Node<K,V> q; K qk;
                        for (q = first; q != null; q = q.next) {
                            if (q.hash == h &&
                                ((qk = q.key) == k ||
                                 (qk != null && k.equals(qk)))) {
                                insertAtFront = false;
                                break;
                            }
                            ++binCount;
                        }
                        if (insertAtFront && binCount >= TREEIFY_THRESHOLD) {
                            insertAtFront = false;
                            ++added;
                            p.next = first;
                            TreeNode<K,V> hd = null, tl = null;
                            for (q = p; q != null; q = q.next) {
                                TreeNode<K,V> t = carryDeadline(new TreeNode<K,V>
                                    (q.hash, q.key, q.val, null, null), q);
                                if ((t.prev = tl) == null)
                                    hd = t;
                                else
                                    tl.next = t;
                                tl = t;
                            }
                            setTabAt(tab, j, new TreeBin<K,V>(hd));
                        }
                    }
                }
                if (insertAtFront) {
                    ++added;
                    p.next = first;
                    setTabAt(tab, j, p);
                }
                p = next;
            }
            table = tab;
            sizeCtl = n - (n >>> 2);
            baseCount = added;
            sizeSeen = added;             // for maxSize: the restored map may be above it
            if (timed) {                  // index every entry that has a deadline
                ensureIndex();
                Traverser<K,V> it = new Traverser<K,V>(tab, n, 0, n);
                for (Node<K,V> q; (q = it.advance()) != null; )
                    file(q);
            }
        }
    }

    // ConcurrentMap methods

    /**
     * {@inheritDoc ConcurrentMap}
     *
     * @return the previous value associated with the specified key,
     *         or {@code null} if there was no mapping for the key
     * @throws NullPointerException if the specified key or value is null
     */
    public V putIfAbsent(K key, V value) {
        V v;
        if (value == null)
            throw new NullPointerException();
        if ((v = get(key)) != null)    // lock-free hit, outside the big putVal (design §7.4)
            return v;
        return putVal(key, value, true);
    }

    /**
     * {@inheritDoc ConcurrentMap}
     *
     * @throws NullPointerException if the specified key is null
     * @return {@inheritDoc ConcurrentMap}
     */
    public boolean remove(Object key, Object value) {
        if (key == null)
            throw new NullPointerException();
        return value != null && replaceNode(key, null, value) != null;
    }

    /**
     * {@inheritDoc ConcurrentMap}
     *
     * @throws NullPointerException if any of the arguments are null
     * @return {@inheritDoc ConcurrentMap}
     */
    public boolean replace(K key, V oldValue, V newValue) {
        if (key == null || oldValue == null || newValue == null)
            throw new NullPointerException();
        return replaceNode(key, newValue, oldValue) != null;
    }

    /**
     * {@inheritDoc ConcurrentMap}
     *
     * @return the previous value associated with the specified key,
     *         or {@code null} if there was no mapping for the key
     * @throws NullPointerException if the specified key or value is null
     */
    public V replace(K key, V value) {
        if (key == null || value == null)
            throw new NullPointerException();
        return replaceNode(key, value, null);
    }

    // Overrides of JDK8+ Map extension method defaults

    /**
     * Returns the value to which the specified key is mapped, or the
     * given default value if this map contains no mapping for the
     * key.
     *
     * @param key the key whose associated value is to be returned
     * @param defaultValue the value to return if this map contains
     * no mapping for the given key
     * @return the mapping for the key, if present; else the default value
     * @throws NullPointerException if the specified key is null
     */
    public V getOrDefault(Object key, V defaultValue) {
        V v;
        return (v = get(key)) == null ? defaultValue : v;
    }

    public void forEach(BiConsumer<? super K, ? super V> action) {
        if (action == null) throw new NullPointerException();
        Node<K,V>[] t;
        if ((t = table) != null) {
            Traverser<K,V> it = withTick(new Traverser<K,V>(t, t.length, 0, t.length));
            for (Node<K,V> p; (p = it.advance()) != null; ) {
                action.accept(p.key, p.val);
            }
        }
    }

    public void replaceAll(BiFunction<? super K, ? super V, ? extends V> function) {
        if (function == null) throw new NullPointerException();
        Node<K,V>[] t;
        if ((t = table) != null) {
            Traverser<K,V> it = withTick(new Traverser<K,V>(t, t.length, 0, t.length));
            for (Node<K,V> p; (p = it.advance()) != null; ) {
                V oldValue = p.val;
                for (K key = p.key;;) {
                    V newValue = function.apply(key, oldValue);
                    if (newValue == null)
                        throw new NullPointerException();
                    if (replaceNode(key, newValue, oldValue) != null ||
                        (oldValue = get(key)) == null)
                        break;
                }
            }
        }
    }

    /**
     * Helper method for EntrySetView.removeIf.
     */
    boolean removeEntryIf(Predicate<? super Entry<K,V>> function) {
        if (function == null) throw new NullPointerException();
        Node<K,V>[] t;
        boolean removed = false;
        if ((t = table) != null) {
            Traverser<K,V> it = withTick(new Traverser<K,V>(t, t.length, 0, t.length));
            for (Node<K,V> p; (p = it.advance()) != null; ) {
                K k = p.key;
                V v = p.val;
                Entry<K,V> e = new SimpleImmutableEntry<>(k, v);
                if (function.test(e) && replaceNode(k, null, v) != null)
                    removed = true;
            }
        }
        return removed;
    }

    /**
     * Helper method for ValuesView.removeIf.
     */
    boolean removeValueIf(Predicate<? super V> function) {
        if (function == null) throw new NullPointerException();
        Node<K,V>[] t;
        boolean removed = false;
        if ((t = table) != null) {
            Traverser<K,V> it = withTick(new Traverser<K,V>(t, t.length, 0, t.length));
            for (Node<K,V> p; (p = it.advance()) != null; ) {
                K k = p.key;
                V v = p.val;
                if (function.test(v) && replaceNode(k, null, v) != null)
                    removed = true;
            }
        }
        return removed;
    }

    /**
     * If the specified key is not already associated with a value,
     * attempts to compute its value using the given mapping function
     * and enters it into this map unless {@code null}.  The entire
     * method invocation is performed atomically.  The supplied
     * function is invoked exactly once per invocation of this method
     * if the key is absent, else not at all.  Some attempted update
     * operations on this map by other threads may be blocked while
     * computation is in progress, so the computation should be short
     * and simple.
     *
     * <p>The mapping function must not modify this map during computation.
     *
     * @param key key with which the specified value is to be associated
     * @param mappingFunction the function to compute a value
     * @return the current (existing or computed) value associated with
     *         the specified key, or null if the computed value is null
     * @throws NullPointerException if the specified key or mappingFunction
     *         is null
     * @throws IllegalStateException if the computation detectably
     *         attempts a recursive update to this map that would
     *         otherwise never complete
     * @throws RuntimeException or Error if the mappingFunction does so,
     *         in which case the mapping is left unestablished
     */
    public V computeIfAbsent(K key, Function<? super K, ? extends V> mappingFunction) {
        if (key == null || mappingFunction == null)
            throw new NullPointerException();
        V v;
        if ((v = get(key)) != null)    // lock-free hit, as for putIfAbsent (design §7.4)
            return v;
        int h = spread(key.hashCode());
        WriteOp op = beginWrite(key, TTL_DEFAULT);
        int dl = newDeadline(op);
        Node<K,V> written = null;
        int expiredFound = 0;
        V val = null;
        int binCount = 0;
        boolean rejected = false;          // full (maxSize): the function is not called
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh; K fk; V fv;
            if (tab == null || (n = tab.length) == 0)
                tab = initTable();
            else if ((f = tabAt(tab, i = (n - 1) & h)) == null) {
                if (atMaxSize()) {
                    rejected = true;
                    break;
                }
                Node<K,V> r = new ReservationNode<K,V>();
                synchronized (r) {
                    if (casTabAt(tab, i, null, r)) {
                        binCount = 1;
                        Node<K,V> node = null;
                        try {
                            if ((val = mappingFunction.apply(key)) != null) {
                                node = newNode(h, key, val, dl);
                                onWrite(op, INS, null, val);
                                lockedHook(op);   // before the node becomes visible
                            }
                        } finally {
                            setTabAt(tab, i, node);
                        }
                        written = node;
                    }
                }
                if (binCount != 0)
                    break;
            }
            else if ((fh = f.hash) == MOVED)
                tab = helpTransfer(tab, f);
            else if (fh == h    // check first node without acquiring lock
                     && ((fk = f.key) == key || (fk != null && key.equals(fk)))
                     && (fv = f.val) != null
                     && !expired(op, f)) {
                afterWrite(op, null, 0);
                return fv;
            }
            else {
                boolean added = false;
                int delta = 0;
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        if (fh >= 0) {
                            binCount = 1;
                            for (Node<K,V> e = f, pred = null;; ++binCount) {
                                K ek;
                                if (e.hash == h &&
                                    ((ek = e.key) == key ||
                                     (ek != null && key.equals(ek)))) {
                                    V ev = e.val;
                                    if (expired(op, e)) {     // absent: compute
                                        expiredFound = 1;
                                        onExpired(op, ev);
                                        if ((val = mappingFunction.apply(key)) != null) {
                                            onWrite(op, INS, null, val);   // events before store()
                                            written = store(tab, i, pred, e, val, dl, op);
                                        }
                                        else {
                                            delta = -1;
                                            if (pred != null)
                                                pred.next = e.next;
                                            else
                                                unlinkHead(tab, i, e.next, op);
                                        }
                                    }
                                    else
                                        val = ev;
                                    break;
                                }
                                pred = e;
                                if ((e = e.next) == null) {
                                    if (atMaxSize())
                                        rejected = true;
                                    else if ((val = mappingFunction.apply(key)) != null) {
                                        if (pred.next != null)
                                            throw new IllegalStateException("Recursive update");
                                        added = true;
                                        pred.next = written = newNode(h, key, val, dl);
                                        onWrite(op, INS, null, val);
                                    }
                                    break;
                                }
                            }
                        }
                        else if (f instanceof TreeBin) {
                            binCount = 2;
                            TreeBin<K,V> t = (TreeBin<K,V>)f;
                            TreeNode<K,V> r, p;
                            if ((r = t.root) != null &&
                                (p = r.findTreeNode(h, key, null)) != null) {
                                V pv = p.val;
                                if (expired(op, p)) {
                                    expiredFound = 1;
                                    onExpired(op, pv);
                                    if ((val = mappingFunction.apply(key)) != null) {
                                        setDeadline(p, dl);
                                        p.val = val;
                                        written = p;
                                        onWrite(op, INS, null, val);
                                    }
                                    else {
                                        delta = -1;
                                        if (t.removeTreeNode(p))
                                            unlinkHead(tab, i, untreeify(t.first), op);
                                    }
                                }
                                else
                                    val = pv;
                            }
                            else if (atMaxSize())
                                rejected = true;
                            else if ((val = mappingFunction.apply(key)) != null) {
                                added = true;
                                t.putTreeVal(h, key, val, dl);
                                written = t.first;
                                onWrite(op, INS, null, val);
                            }
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                        lockedHook(op);
                    }
                }
                if (binCount != 0) {
                    if (binCount >= TREEIFY_THRESHOLD)
                        treeifyBin(tab, i);
                    if (!added) {
                        if (delta != 0)
                            addCount(delta, -1);
                        if (rejected)
                            return afterRejectedWrite(op, written, expiredFound, key, null);
                        afterWrite(op, written, expiredFound);
                        return val;
                    }
                    break;
                }
            }
        }
        if (rejected)                       // empty bin, map full
            return afterRejectedWrite(op, null, 0, key, null);
        if (val != null)
            addCount(1L, binCount);
        afterWrite(op, written, expiredFound);
        return val;
    }

    /**
     * If the value for the specified key is present, attempts to
     * compute a new mapping given the key and its current mapped
     * value.  The entire method invocation is performed atomically.
     * The supplied function is invoked exactly once per invocation of
     * this method if the key is present, else not at all.  Some
     * attempted update operations on this map by other threads may be
     * blocked while computation is in progress, so the computation
     * should be short and simple.
     *
     * <p>The remapping function must not modify this map during computation.
     *
     * @param key key with which a value may be associated
     * @param remappingFunction the function to compute a value
     * @return the new value associated with the specified key, or null if none
     * @throws NullPointerException if the specified key or remappingFunction
     *         is null
     * @throws IllegalStateException if the computation detectably
     *         attempts a recursive update to this map that would
     *         otherwise never complete
     * @throws RuntimeException or Error if the remappingFunction does so,
     *         in which case the mapping is unchanged
     */
    public V computeIfPresent(K key, BiFunction<? super K, ? super V, ? extends V> remappingFunction) {
        if (key == null || remappingFunction == null)
            throw new NullPointerException();
        int h = spread(key.hashCode());
        WriteOp op = beginWrite(key, TTL_DEFAULT);
        int dl = newDeadline(op);
        Node<K,V> written = null;
        int expiredFound = 0;
        V val = null;
        int delta = 0;
        int binCount = 0;
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh;
            if (tab == null || (n = tab.length) == 0)
                tab = initTable();
            else if ((f = tabAt(tab, i = (n - 1) & h)) == null)
                break;
            else if ((fh = f.hash) == MOVED)
                tab = helpTransfer(tab, f);
            else {
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        if (fh >= 0) {
                            binCount = 1;
                            for (Node<K,V> e = f, pred = null;; ++binCount) {
                                K ek;
                                if (e.hash == h &&
                                    ((ek = e.key) == key ||
                                     (ek != null && key.equals(ek)))) {
                                    V ev = e.val;
                                    if (expired(op, e)) {      // absent: no call
                                        expiredFound = 1;
                                        onExpired(op, ev);
                                        val = null;
                                    }
                                    else
                                        val = remappingFunction.apply(key, ev);
                                    if (val != null) {
                                        onWrite(op, UPD, ev, val);   // events before store()
                                        written = store(tab, i, pred, e, val, dl, op);
                                    }
                                    else {
                                        if (expiredFound == 0)
                                            onWrite(op, DEL, ev, null);
                                        delta = -1;
                                        Node<K,V> en = e.next;
                                        if (pred != null)
                                            pred.next = en;
                                        else
                                            unlinkHead(tab, i, en, op);
                                    }
                                    break;
                                }
                                pred = e;
                                if ((e = e.next) == null)
                                    break;
                            }
                        }
                        else if (f instanceof TreeBin) {
                            binCount = 2;
                            TreeBin<K,V> t = (TreeBin<K,V>)f;
                            TreeNode<K,V> r, p;
                            if ((r = t.root) != null &&
                                (p = r.findTreeNode(h, key, null)) != null) {
                                V pv = p.val;
                                if (expired(op, p)) {
                                    expiredFound = 1;
                                    onExpired(op, pv);
                                    val = null;
                                }
                                else
                                    val = remappingFunction.apply(key, pv);
                                if (val != null) {
                                    setDeadline(p, dl);
                                    p.val = val;
                                    written = p;
                                    onWrite(op, UPD, pv, val);
                                }
                                else {
                                    if (expiredFound == 0)
                                        onWrite(op, DEL, pv, null);
                                    delta = -1;
                                    if (t.removeTreeNode(p))
                                        unlinkHead(tab, i, untreeify(t.first), op);
                                }
                            }
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                        lockedHook(op);
                    }
                }
                if (binCount != 0)
                    break;
            }
        }
        if (delta != 0)
            addCount((long)delta, binCount);
        afterWrite(op, written, expiredFound);
        return val;
    }

    /**
     * Attempts to compute a mapping for the specified key and its
     * current mapped value (or {@code null} if there is no current
     * mapping). The entire method invocation is performed atomically.
     * The supplied function is invoked exactly once per invocation of
     * this method.  Some attempted update operations on this map by
     * other threads may be blocked while computation is in progress,
     * so the computation should be short and simple.
     *
     * <p>The remapping function must not modify this map during computation.
     *
     * @param key key with which the specified value is to be associated
     * @param remappingFunction the function to compute a value
     * @return the new value associated with the specified key, or null if none
     * @throws NullPointerException if the specified key or remappingFunction
     *         is null
     * @throws IllegalStateException if the computation detectably
     *         attempts a recursive update to this map that would
     *         otherwise never complete
     * @throws RuntimeException or Error if the remappingFunction does so,
     *         in which case the mapping is unchanged
     */
    public V compute(K key,
                     BiFunction<? super K, ? super V, ? extends V> remappingFunction) {
        if (key == null || remappingFunction == null)
            throw new NullPointerException();
        int h = spread(key.hashCode());
        WriteOp op = beginWrite(key, TTL_DEFAULT);
        int dl = newDeadline(op);
        Node<K,V> written = null;
        int expiredFound = 0;
        V val = null;
        V refused = null;                  // a new value not stored: the map was full
        int delta = 0;
        int binCount = 0;
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh;
            if (tab == null || (n = tab.length) == 0)
                tab = initTable();
            else if ((f = tabAt(tab, i = (n - 1) & h)) == null) {
                Node<K,V> r = new ReservationNode<K,V>();
                synchronized (r) {
                    if (casTabAt(tab, i, null, r)) {
                        binCount = 1;
                        Node<K,V> node = null;
                        try {
                            if ((val = remappingFunction.apply(key, null)) != null) {
                                if (atMaxSize()) {
                                    refused = val;
                                    val = null;
                                }
                                else {
                                    delta = 1;
                                    node = newNode(h, key, val, dl);
                                    onWrite(op, INS, null, val);
                                    lockedHook(op);   // before the node becomes visible
                                }
                            }
                        } finally {
                            setTabAt(tab, i, node);
                        }
                        written = node;
                    }
                }
                if (binCount != 0)
                    break;
            }
            else if ((fh = f.hash) == MOVED)
                tab = helpTransfer(tab, f);
            else {
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        if (fh >= 0) {
                            binCount = 1;
                            for (Node<K,V> e = f, pred = null;; ++binCount) {
                                K ek;
                                if (e.hash == h &&
                                    ((ek = e.key) == key ||
                                     (ek != null && key.equals(ek)))) {
                                    V ev = e.val;
                                    boolean exp = expired(op, e);   // expired = absent
                                    if (exp) {
                                        expiredFound = 1;
                                        onExpired(op, ev);
                                    }
                                    val = remappingFunction.apply(key, exp ? null : ev);
                                    if (val != null) {
                                        if (exp)                       // events before store()
                                            onWrite(op, INS, null, val);
                                        else
                                            onWrite(op, UPD, ev, val);
                                        written = store(tab, i, pred, e, val, dl, op);
                                    }
                                    else {
                                        if (!exp)
                                            onWrite(op, DEL, ev, null);
                                        delta = -1;
                                        Node<K,V> en = e.next;
                                        if (pred != null)
                                            pred.next = en;
                                        else
                                            unlinkHead(tab, i, en, op);
                                    }
                                    break;
                                }
                                pred = e;
                                if ((e = e.next) == null) {
                                    val = remappingFunction.apply(key, null);
                                    if (val != null && atMaxSize()) {
                                        refused = val;
                                        val = null;
                                    }
                                    else if (val != null) {
                                        if (pred.next != null)
                                            throw new IllegalStateException("Recursive update");
                                        delta = 1;
                                        pred.next = written = newNode(h, key, val, dl);
                                        onWrite(op, INS, null, val);
                                    }
                                    break;
                                }
                            }
                        }
                        else if (f instanceof TreeBin) {
                            binCount = 1;
                            TreeBin<K,V> t = (TreeBin<K,V>)f;
                            TreeNode<K,V> r, p;
                            if ((r = t.root) != null)
                                p = r.findTreeNode(h, key, null);
                            else
                                p = null;
                            boolean exp = p != null && expired(op, p);
                            V pv = (p == null) ? null : p.val;
                            if (exp) {
                                expiredFound = 1;
                                onExpired(op, pv);
                            }
                            val = remappingFunction.apply(key, exp ? null : pv);
                            if (val != null && p == null && atMaxSize()) {
                                refused = val;
                                val = null;
                            }
                            else if (val != null) {
                                if (p != null) {
                                    setDeadline(p, dl);
                                    p.val = val;
                                    written = p;
                                    if (exp)
                                        onWrite(op, INS, null, val);
                                    else
                                        onWrite(op, UPD, pv, val);
                                }
                                else {
                                    delta = 1;
                                    t.putTreeVal(h, key, val, dl);
                                    written = t.first;
                                    onWrite(op, INS, null, val);
                                }
                            }
                            else if (p != null) {
                                if (!exp)
                                    onWrite(op, DEL, pv, null);
                                delta = -1;
                                if (t.removeTreeNode(p))
                                    unlinkHead(tab, i, untreeify(t.first), op);
                            }
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                        lockedHook(op);
                    }
                }
                if (binCount != 0) {
                    if (binCount >= TREEIFY_THRESHOLD)
                        treeifyBin(tab, i);
                    break;
                }
            }
        }
        if (delta != 0)
            addCount((long)delta, binCount);
        if (refused != null)
            return afterRejectedWrite(op, written, expiredFound, key, refused);
        afterWrite(op, written, expiredFound);
        return val;
    }

    /**
     * If the specified key is not already associated with a
     * (non-null) value, associates it with the given value.
     * Otherwise, replaces the value with the results of the given
     * remapping function, or removes if {@code null}. The entire
     * method invocation is performed atomically.  Some attempted
     * update operations on this map by other threads may be blocked
     * while computation is in progress, so the computation should be
     * short and simple, and must not attempt to update any other
     * mappings of this Map.
     *
     * @param key key with which the specified value is to be associated
     * @param value the value to use if absent
     * @param remappingFunction the function to recompute a value if present
     * @return the new value associated with the specified key, or null if none
     * @throws NullPointerException if the specified key or the
     *         remappingFunction is null
     * @throws RuntimeException or Error if the remappingFunction does so,
     *         in which case the mapping is unchanged
     */
    public V merge(K key, V value, BiFunction<? super V, ? super V, ? extends V> remappingFunction) {
        if (key == null || value == null || remappingFunction == null)
            throw new NullPointerException();
        int h = spread(key.hashCode());
        WriteOp op = beginWrite(key, TTL_DEFAULT);
        int dl = newDeadline(op);
        Node<K,V> written = null;
        int expiredFound = 0;
        V val = null;
        int delta = 0;
        int binCount = 0;
        boolean rejected = false;          // the map was full (maxSize)
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh;
            if (tab == null || (n = tab.length) == 0)
                tab = initTable();
            else if ((f = tabAt(tab, i = (n - 1) & h)) == null) {
                if (atMaxSize()) {
                    rejected = true;
                    break;
                }
                Node<K,V> x = newNode(h, key, value, dl);
                if (insertIntoEmptyBin(tab, i, x, op)) {
                    delta = 1;
                    val = value;
                    written = x;
                    break;
                }
            }
            else if ((fh = f.hash) == MOVED)
                tab = helpTransfer(tab, f);
            else {
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        if (fh >= 0) {
                            binCount = 1;
                            for (Node<K,V> e = f, pred = null;; ++binCount) {
                                K ek;
                                if (e.hash == h &&
                                    ((ek = e.key) == key ||
                                     (ek != null && key.equals(ek)))) {
                                    V ev = e.val;
                                    boolean exp = expired(op, e);   // absent: take value
                                    if (exp) {
                                        expiredFound = 1;
                                        onExpired(op, ev);
                                        val = value;
                                    }
                                    else
                                        val = remappingFunction.apply(ev, value);
                                    if (val != null) {
                                        if (exp)                       // events before store()
                                            onWrite(op, INS, null, val);
                                        else
                                            onWrite(op, UPD, ev, val);
                                        written = store(tab, i, pred, e, val, dl, op);
                                    }
                                    else {
                                        onWrite(op, DEL, ev, null);
                                        delta = -1;
                                        Node<K,V> en = e.next;
                                        if (pred != null)
                                            pred.next = en;
                                        else
                                            unlinkHead(tab, i, en, op);
                                    }
                                    break;
                                }
                                pred = e;
                                if ((e = e.next) == null) {
                                    if (atMaxSize())
                                        rejected = true;
                                    else {
                                        delta = 1;
                                        val = value;
                                        pred.next = written = newNode(h, key, val, dl);
                                        onWrite(op, INS, null, val);
                                    }
                                    break;
                                }
                            }
                        }
                        else if (f instanceof TreeBin) {
                            binCount = 2;
                            TreeBin<K,V> t = (TreeBin<K,V>)f;
                            TreeNode<K,V> r = t.root;
                            TreeNode<K,V> p = (r == null) ? null :
                                r.findTreeNode(h, key, null);
                            boolean exp = p != null && expired(op, p);
                            V pv = (p == null) ? null : p.val;
                            if (exp) {
                                expiredFound = 1;
                                onExpired(op, pv);
                            }
                            if (p == null && atMaxSize()) {
                                rejected = true;    // val stays null
                            }
                            else if ((val = (p == null || exp) ? value :
                                      remappingFunction.apply(pv, value)) != null) {
                                if (p != null) {
                                    setDeadline(p, dl);
                                    p.val = val;
                                    written = p;
                                    if (exp)
                                        onWrite(op, INS, null, val);
                                    else
                                        onWrite(op, UPD, pv, val);
                                }
                                else {
                                    delta = 1;
                                    t.putTreeVal(h, key, val, dl);
                                    written = t.first;
                                    onWrite(op, INS, null, val);
                                }
                            }
                            else if (p != null) {
                                onWrite(op, DEL, pv, null);
                                delta = -1;
                                if (t.removeTreeNode(p))
                                    unlinkHead(tab, i, untreeify(t.first), op);
                            }
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                        lockedHook(op);
                    }
                }
                if (binCount != 0) {
                    if (binCount >= TREEIFY_THRESHOLD)
                        treeifyBin(tab, i);
                    break;
                }
            }
        }
        if (delta != 0)
            addCount((long)delta, binCount);
        if (rejected)
            return afterRejectedWrite(op, written, expiredFound, key, value);
        afterWrite(op, written, expiredFound);
        return val;
    }

    // Hashtable legacy methods

    /**
     * Tests if some key maps into the specified value in this table.
     *
     * <p>Note that this method is identical in functionality to
     * {@link #containsValue(Object)}, and exists solely to ensure
     * full compatibility with class {@link Hashtable},
     * which supported this method prior to introduction of the
     * Java Collections Framework.
     *
     * @param  value a value to search for
     * @return {@code true} if and only if some key maps to the
     *         {@code value} argument in this table as
     *         determined by the {@code equals} method;
     *         {@code false} otherwise
     * @throws NullPointerException if the specified value is null
     */
    public boolean contains(Object value) {
        return containsValue(value);
    }

    /**
     * Returns an enumeration of the keys in this table.
     *
     * @return an enumeration of the keys in this table
     * @see #keySet()
     */
    public Enumeration<K> keys() {
        Node<K,V>[] t;
        int f = (t = table) == null ? 0 : t.length;
        return new KeyIterator<K,V>(t, f, 0, f, this);
    }

    /**
     * Returns an enumeration of the values in this table.
     *
     * @return an enumeration of the values in this table
     * @see #values()
     */
    public Enumeration<V> elements() {
        Node<K,V>[] t;
        int f = (t = table) == null ? 0 : t.length;
        return new ValueIterator<K,V>(t, f, 0, f, this);
    }

    // ObservableConcurrentHashMap-only methods

    /**
     * Returns the number of mappings. This method should be used
     * instead of {@link #size} because a ObservableConcurrentHashMap may
     * contain more mappings than can be represented as an int. The
     * value returned is an estimate; the actual count may differ if
     * there are concurrent insertions or removals.
     * May count expired entries not yet removed (see {@link #size()}).
     *
     * @return the number of mappings
     * @since 1.8
     */
    public long mappingCount() {
        drainIfDue();
        long n = sumCount();
        return (n < 0L) ? 0L : n; // ignore transient negative values
    }

    /**
     * Creates a new {@link Set} backed by a ObservableConcurrentHashMap
     * from the given type to {@code Boolean.TRUE}.
     *
     * @param <K> the element type of the returned set
     * @return the new set
     * @since 1.8
     */
    public static <K> KeySetView<K,Boolean> newKeySet() {
        return new KeySetView<K,Boolean>
            (new ObservableConcurrentHashMap<K,Boolean>(), Boolean.TRUE);
    }

    /**
     * Creates a new {@link Set} backed by a ObservableConcurrentHashMap
     * from the given type to {@code Boolean.TRUE}.
     *
     * @param initialCapacity The implementation performs internal
     * sizing to accommodate this many elements.
     * @param <K> the element type of the returned set
     * @return the new set
     * @throws IllegalArgumentException if the initial capacity of
     * elements is negative
     * @since 1.8
     */
    public static <K> KeySetView<K,Boolean> newKeySet(int initialCapacity) {
        return new KeySetView<K,Boolean>
            (new ObservableConcurrentHashMap<K,Boolean>(initialCapacity), Boolean.TRUE);
    }

    /**
     * Returns a {@link Set} view of the keys in this map, using the
     * given common mapped value for any additions (i.e., {@link
     * Collection#add} and {@link Collection#addAll(Collection)}).
     * This is of course only appropriate if it is acceptable to use
     * the same value for all additions from this view.
     *
     * @param mappedValue the mapped value to use for any additions
     * @return the set view
     * @throws NullPointerException if the mappedValue is null
     */
    public KeySetView<K,V> keySet(V mappedValue) {
        if (mappedValue == null)
            throw new NullPointerException();
        return new KeySetView<K,V>(this, mappedValue);
    }

    /* ---------------- Special Nodes -------------- */

    /**
     * A node inserted at head of bins during transfer operations.
     */
    static final class ForwardingNode<K,V> extends Node<K,V> {
        final Node<K,V>[] nextTable;
        ForwardingNode(Node<K,V>[] tab) {
            super(MOVED, null, null);
            this.nextTable = tab;
        }

        Node<K,V> find(int h, Object k) {
            // loop to avoid arbitrarily deep recursion on forwarding nodes
            outer: for (Node<K,V>[] tab = nextTable;;) {
                Node<K,V> e; int n;
                if (k == null || tab == null || (n = tab.length) == 0 ||
                    (e = tabAt(tab, (n - 1) & h)) == null)
                    return null;
                for (;;) {
                    int eh; K ek;
                    if ((eh = e.hash) == h &&
                        ((ek = e.key) == k || (ek != null && k.equals(ek))))
                        return e;
                    if (eh < 0) {
                        if (e instanceof ForwardingNode) {
                            tab = ((ForwardingNode<K,V>)e).nextTable;
                            continue outer;
                        }
                        else
                            return e.find(h, k);
                    }
                    if ((e = e.next) == null)
                        return null;
                }
            }
        }
    }

    /**
     * A place-holder node used in computeIfAbsent and compute.
     */
    static final class ReservationNode<K,V> extends Node<K,V> {
        ReservationNode() {
            super(RESERVED, null, null);
        }

        Node<K,V> find(int h, Object k) {
            return null;
        }
    }

    /* ---------------- Table Initialization and Resizing -------------- */

    /**
     * Returns the stamp bits for resizing a table of size n.
     * Must be negative when shifted left by RESIZE_STAMP_SHIFT.
     */
    static final int resizeStamp(int n) {
        return Integer.numberOfLeadingZeros(n) | (1 << (RESIZE_STAMP_BITS - 1));
    }

    /**
     * Initializes table, using the size recorded in sizeCtl.
     */
    private final Node<K,V>[] initTable() {
        Node<K,V>[] tab; int sc;
        while ((tab = table) == null || tab.length == 0) {
            if ((sc = sizeCtl) < 0)
                Thread.yield(); // lost initialization race; just spin
            else if (U.compareAndSetInt(this, SIZECTL, sc, -1)) {
                try {
                    if ((tab = table) == null || tab.length == 0) {
                        int n = (sc > 0) ? sc : DEFAULT_CAPACITY;
                        @SuppressWarnings("unchecked")
                        Node<K,V>[] nt = (Node<K,V>[])new Node<?,?>[n];
                        table = tab = nt;
                        sc = n - (n >>> 2);
                    }
                } finally {
                    sizeCtl = sc;
                }
                break;
            }
        }
        return tab;
    }

    /**
     * Adds to count, and if table is too small and not already
     * resizing, initiates transfer. If already resizing, helps
     * perform transfer if work is available.  Rechecks occupancy
     * after a transfer to see if another resize is already needed
     * because resizings are lagging additions.
     *
     * @param x the count to add
     * @param check if <0, don't check resize, if <= 1 only check if uncontended
     */
    private final void addCount(long x, int check) {
        CounterCell[] cs; long b, s;
        if ((cs = counterCells) != null ||
            !U.compareAndSetLong(this, BASECOUNT, b = baseCount, s = b + x)) {
            CounterCell c; long v; int m;
            boolean uncontended = true;
            if (cs == null || (m = cs.length - 1) < 0 ||
                (c = cs[getProbe() & m]) == null ||
                !(uncontended =
                  U.compareAndSetLong(c, CELLVALUE, v = c.value, v + x))) {
                fullAddCount(x, uncontended);
                return;
            }
            if (check <= 1)
                return;
            s = sumCount();
        }
        if (check >= 0) {
            Node<K,V>[] tab, nt; int n, sc;
            while (s >= (long)(sc = sizeCtl) && (tab = table) != null &&
                   (n = tab.length) < MAXIMUM_CAPACITY) {
                int rs = resizeStamp(n) << RESIZE_STAMP_SHIFT;
                if (sc < 0) {
                    if (sc == rs + MAX_RESIZERS || sc == rs + 1 ||
                        (nt = nextTable) == null || transferIndex <= 0)
                        break;
                    if (U.compareAndSetInt(this, SIZECTL, sc, sc + 1))
                        transfer(tab, nt);
                }
                else if (U.compareAndSetInt(this, SIZECTL, sc, rs + 2))
                    transfer(tab, null);
                s = sumCount();
            }
        }
    }

    /**
     * Helps transfer if a resize is in progress.
     */
    final Node<K,V>[] helpTransfer(Node<K,V>[] tab, Node<K,V> f) {
        Node<K,V>[] nextTab; int sc;
        if (tab != null && (f instanceof ForwardingNode) &&
            (nextTab = ((ForwardingNode<K,V>)f).nextTable) != null) {
            int rs = resizeStamp(tab.length) << RESIZE_STAMP_SHIFT;
            while (nextTab == nextTable && table == tab &&
                   (sc = sizeCtl) < 0) {
                if (sc == rs + MAX_RESIZERS || sc == rs + 1 ||
                    transferIndex <= 0)
                    break;
                if (U.compareAndSetInt(this, SIZECTL, sc, sc + 1)) {
                    transfer(tab, nextTab);
                    break;
                }
            }
            return nextTab;
        }
        return table;
    }

    /**
     * Tries to presize table to accommodate the given number of elements.
     *
     * @param size number of elements (doesn't need to be perfectly accurate)
     */
    private final void tryPresize(int size) {
        int c = (size >= (MAXIMUM_CAPACITY >>> 1)) ? MAXIMUM_CAPACITY :
            tableSizeFor(size + (size >>> 1) + 1);
        int sc;
        while ((sc = sizeCtl) >= 0) {
            Node<K,V>[] tab = table; int n;
            if (tab == null || (n = tab.length) == 0) {
                n = (sc > c) ? sc : c;
                if (U.compareAndSetInt(this, SIZECTL, sc, -1)) {
                    try {
                        if (table == tab) {
                            @SuppressWarnings("unchecked")
                            Node<K,V>[] nt = (Node<K,V>[])new Node<?,?>[n];
                            table = nt;
                            sc = n - (n >>> 2);
                        }
                    } finally {
                        sizeCtl = sc;
                    }
                }
            }
            else if (c <= sc || n >= MAXIMUM_CAPACITY)
                break;
            else if (tab == table) {
                int rs = resizeStamp(n);
                if (U.compareAndSetInt(this, SIZECTL, sc,
                                        (rs << RESIZE_STAMP_SHIFT) + 2))
                    transfer(tab, null);
            }
        }
    }

    /**
     * Moves and/or copies the nodes in each bin to new table. See
     * above for explanation.
     */
    private final void transfer(Node<K,V>[] tab, Node<K,V>[] nextTab) {
        int n = tab.length, stride;
        if ((stride = (NCPU > 1) ? (n >>> 3) / NCPU : n) < MIN_TRANSFER_STRIDE)
            stride = MIN_TRANSFER_STRIDE; // subdivide range
        if (nextTab == null) {            // initiating
            try {
                @SuppressWarnings("unchecked")
                Node<K,V>[] nt = (Node<K,V>[])new Node<?,?>[n << 1];
                nextTab = nt;
            } catch (Throwable ex) {      // try to cope with OOME
                sizeCtl = Integer.MAX_VALUE;
                return;
            }
            nextTable = nextTab;
            transferIndex = n;
        }
        int nextn = nextTab.length;
        ForwardingNode<K,V> fwd = new ForwardingNode<K,V>(nextTab);
        boolean advance = true;
        boolean finishing = false; // to ensure sweep before committing nextTab
        for (int i = 0, bound = 0;;) {
            Node<K,V> f; int fh;
            while (advance) {
                int nextIndex, nextBound;
                if (--i >= bound || finishing)
                    advance = false;
                else if ((nextIndex = transferIndex) <= 0) {
                    i = -1;
                    advance = false;
                }
                else if (U.compareAndSetInt
                         (this, TRANSFERINDEX, nextIndex,
                          nextBound = (nextIndex > stride ?
                                       nextIndex - stride : 0))) {
                    bound = nextBound;
                    i = nextIndex - 1;
                    advance = false;
                }
            }
            if (i < 0 || i >= n || i + n >= nextn) {
                int sc;
                if (finishing) {
                    nextTable = null;
                    table = nextTab;
                    sizeCtl = (n << 1) - (n >>> 1);
                    return;
                }
                if (U.compareAndSetInt(this, SIZECTL, sc = sizeCtl, sc - 1)) {
                    if ((sc - 2) != resizeStamp(n) << RESIZE_STAMP_SHIFT)
                        return;
                    finishing = advance = true;
                    i = n; // recheck before commit
                }
            }
            else if ((f = tabAt(tab, i)) == null)
                advance = casTabAt(tab, i, null, fwd);
            else if ((fh = f.hash) == MOVED)
                advance = true; // already processed
            else {
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        Node<K,V> ln, hn;
                        if (fh >= 0) {
                            int runBit = fh & n;
                            Node<K,V> lastRun = f;
                            for (Node<K,V> p = f.next; p != null; p = p.next) {
                                int b = p.hash & n;
                                if (b != runBit) {
                                    runBit = b;
                                    lastRun = p;
                                }
                            }
                            if (runBit == 0) {
                                ln = lastRun;
                                hn = null;
                            }
                            else {
                                hn = lastRun;
                                ln = null;
                            }
                            for (Node<K,V> p = f; p != lastRun; p = p.next) {
                                // copies keep their class: a TimedNode stays timed
                                if ((p.hash & n) == 0)
                                    ln = copyOf(p, ln);
                                else
                                    hn = copyOf(p, hn);
                            }
                            setTabAt(nextTab, i, ln);
                            setTabAt(nextTab, i + n, hn);
                            setTabAt(tab, i, fwd);
                            advance = true;
                        }
                        else if (f instanceof TreeBin) {
                            TreeBin<K,V> t = (TreeBin<K,V>)f;
                            TreeNode<K,V> lo = null, loTail = null;
                            TreeNode<K,V> hi = null, hiTail = null;
                            int lc = 0, hc = 0;
                            for (Node<K,V> e = t.first; e != null; e = e.next) {
                                int h = e.hash;
                                TreeNode<K,V> p = carryDeadline(new TreeNode<K,V>
                                    (h, e.key, e.val, null, null), e);
                                if ((h & n) == 0) {
                                    if ((p.prev = loTail) == null)
                                        lo = p;
                                    else
                                        loTail.next = p;
                                    loTail = p;
                                    ++lc;
                                }
                                else {
                                    if ((p.prev = hiTail) == null)
                                        hi = p;
                                    else
                                        hiTail.next = p;
                                    hiTail = p;
                                    ++hc;
                                }
                            }
                            ln = (lc <= UNTREEIFY_THRESHOLD) ? untreeify(lo) :
                                (hc != 0) ? new TreeBin<K,V>(lo) : t;
                            hn = (hc <= UNTREEIFY_THRESHOLD) ? untreeify(hi) :
                                (lc != 0) ? new TreeBin<K,V>(hi) : t;
                            setTabAt(nextTab, i, ln);
                            setTabAt(nextTab, i + n, hn);
                            setTabAt(tab, i, fwd);
                            advance = true;
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                    }
                }
            }
        }
    }

    /* ---------------- Expiry support -------------- */

    /*
     * Design: docs/architecture.md. Summary:
     *
     * - Each node carries an int deadline in ticks of 2^28 ns (~268 ms),
     *   counted from expiryOrigin; 0 means "never". Deadlines are rounded
     *   up, so an entry is never treated as expired before its TTL.
     * - Reads observe, writes and maintenance mutate: get and traversers
     *   only hide expired entries; writes that meet an expired entry
     *   under the bin lock treat it as absent; a gated single drainer
     *   physically removes the rest.
     * - Index: writers push a node onto one of several padded, lock-free
     *   intake stacks (one CAS). The drainer, which is the only thread
     *   touching the wheel slots, moves intake nodes into a single-level
     *   hashed wheel and processes due slots. Nodes whose deadline moved
     *   are re-filed when their slot drains; references are validated by
     *   key under the bin lock, so copies made by transfer/treeify are
     *   handled.
     */

    /** log2 of the tick length in nanoseconds (2^28 ns ~ 268 ms). */
    static final int TICK_SHIFT = 28;

    /* Internal TTL codes; positive values below TTL_KEEP are nanoseconds. */
    static final long TTL_DEFAULT = -1L;
    static final long TTL_EXPIRED = 0L;
    static final long TTL_KEEP    = Long.MAX_VALUE - 1;
    static final long TTL_NEVER   = Long.MAX_VALUE;

    /** Wheel slots; one revolution = 4096 ticks ~ 18 minutes. */
    static final int WHEEL_SLOTS = 4096;
    /** Default drain budget: wheel nodes visited per run (design §9.2). */
    static final int DRAIN_NODE_BUDGET = 1024;
    /** Default drain budget: nanoseconds per run, checked every 16 nodes. */
    static final long DRAIN_TIME_BUDGET = 1_000_000L;

    /** Minimum index garbage (nodes) before a compaction sweep starts. */
    static final int COMPACT_SLACK = 4096;
    /** Intake nodes per stripe above which a writer drains or waits (design §9.5). */
    static final int INTAKE_BACKLOG = 1 << 14;
    /** Longest a writer waits for another thread's drain under back-pressure. */
    static final long INTAKE_WAIT_NANOS = 1_000_000L;

    static final int DRAIN_IDLE = 0, DRAIN_REQUIRED = 1, DRAIN_PROCESSING = 2;

    /** Upper bound on expiry shards (threads filing and draining in parallel). */
    static final int MAX_EXPIRY_SHARDS = 8;

    /**
     * Default number of expiry shards: one per 4 CPUs, a power of two, so 1
     * on up to 7 CPUs. Computed when a map creates its index, not frozen in
     * a constant: NCPU is set again at run time when loading an AOT cache.
     */
    static int defaultExpiryShards() {
        return Math.min(MAX_EXPIRY_SHARDS, Integer.highestOneBit(Math.max(1, NCPU / 4)));
    }

    /**
     * How many drains (of any shard of any map) the current thread is
     * inside. A thread that drains never waits for another drain, and never
     * starts a nested one, so no two drains can wait for each other in a
     * cycle (listeners run inside drains and may call into maps). Holds a
     * JDK type only, so it pins no class loader.
     */
    private static final ThreadLocal<int[]> DRAINING = ThreadLocal.withInitial(() -> new int[1]);

    /** True if the current thread is inside a drain (see DRAINING). */
    static boolean isDraining() {
        return DRAINING.get()[0] != 0;
    }

    /** Terminates every intake and slot list, so indexed nodes have non-null nextExpiry. */
    static final TimedNode<Object,Object> EXPIRY_END = new TimedNode<Object,Object>(0, null, null, null);

    @SuppressWarnings("unchecked")
    static <K,V> TimedNode<K,V> expiryEnd() {
        return (TimedNode<K,V>)(TimedNode<?,?>)EXPIRY_END;
    }

    /** Converts a TTL argument to an internal code. */
    static long ttlCode(Duration ttl) {
        if (ttl == null)
            throw new NullPointerException();
        if (ttl.equals(EXPIRY_NEVER))
            return TTL_NEVER;
        if (ttl.equals(KEEP_TTL))
            return TTL_KEEP;
        if (ttl.isZero() || ttl.isNegative())
            return TTL_EXPIRED;
        long n;
        try {
            n = ttl.toNanos();
        } catch (ArithmeticException tooLong) {
            return TTL_NEVER;               // ~292 years: beyond the tick range anyway
        }
        return Math.min(n, TTL_KEEP - 1);
    }

    /** The tick containing time now (ticks start at 1). */
    final int tickAt(long now) {
        return tickAt(now, expiryOrigin);
    }

    /** The tick containing time now on a scale starting at origin. */
    static int tickAt(long now, long origin) {
        long t = now - origin;
        if (t < 0L)
            t = 0L;
        long k = (t >>> TICK_SHIFT) + 1L;
        return (k >= Integer.MAX_VALUE) ? Integer.MAX_VALUE - 1 : (int)k;
    }

    /**
     * The deadline tick for an entry written at time now with the given
     * TTL in nanoseconds: the first tick that starts at or after now+ttl.
     * Saturates to 0 (never) beyond the int tick range (~18 years).
     */
    final int deadlineAt(long ttl, long now) {
        if (ttl == TTL_NEVER)
            return 0;
        long t = now - expiryOrigin;
        if (t < 0L)
            t = 0L;
        if (ttl > Long.MAX_VALUE - t)
            return 0;
        long k = Math.ceilDiv(t + ttl, 1L << TICK_SHIFT) + 1L;
        return (k >= Integer.MAX_VALUE) ? 0 : (int)k;
    }

    /** The time at which tick t begins. */
    final long tickStart(int t) {
        return expiryOrigin + ((long)(t - 1) << TICK_SHIFT);
    }

    /** Tick snapshot for traversals; 0 (skip nothing) if no TTL was ever set. */
    final int readTick() {
        return (index == null) ? 0 : tickForRead();
    }

    /** Sets a traverser's expiry snapshot. */
    final <T extends Traverser<K,V>> T withTick(T it) {
        it.expiryTick = readTick();
        return it;
    }

    /**
     * Per-operation expiry context, computed with one clock read
     * (design §4). nowTick is 0 when the map has no TTLs and the
     * operation sets none: then no node can be expired and nothing
     * needs indexing.
     */
    static final class WriteOp {
        int nowTick;        // 0 = untimed operation
        int deadline;       // deadline for entries this operation writes
        boolean keep;       // KEEP_TTL: updates keep the existing deadline
        // events (design §10); ls == null: nobody listens, nothing recorded
        ListenerSupport ls;
        Object key;
        Object expiredOld;  // value of an expired entry this operation removed or reused
        int type;           // INS / UPD / DEL, or 0 for no change
        Object oldV, newV;
        boolean built;      // events built (once, under the lock or after it)
        boolean firedLocked; // under-lock delivery done
        int asyncLane;      // mode D: lane + 1 if queued, -1 if rejected, 0 if neither
        ListenerSupport.Registration[] regs;
        MapEvent<?,?> e1, e2;   // DELETED(EXPIRED) first, then the operation's own event
        Throwable failure;      // a listener's Error, rethrown once the bookkeeping is done
    }

    /** Records a listener Error (null: none) for rethrowing at the end of the operation. */
    static void fail(WriteOp op, Throwable t) {
        if (t != null)
            op.failure = ListenerSupport.first(op.failure, t);
    }

    /** Rethrows a listener Error collected by ListenerSupport (always an Error). */
    static void rethrowListenerFailure(Throwable t) {
        if (t instanceof Error e)
            throw e;
        if (t instanceof RuntimeException e)
            throw e;
        throw new IllegalStateException(t);
    }

    /**
     * Resolves a TTL code for a write. Returns null for an untimed
     * operation (the common case for maps without TTLs: no allocation).
     */
    private WriteOp beginWrite(Object key, long ttlCode) {
        // small, so C2 inlines it on hot paths: maps without TTLs and
        // listeners never make the out-of-line call
        return (ttlCode == TTL_DEFAULT && defaultTtl == TTL_NEVER &&
                index == null && listeners == null)
            ? null : beginTimedWrite(key, ttlCode);
    }

    private WriteOp beginTimedWrite(Object key, long ttlCode) {
        long ttl = (ttlCode == TTL_DEFAULT) ? defaultTtl : ttlCode;
        boolean keep = (ttl == TTL_KEEP);
        if (keep)
            ttl = defaultTtl;
        ListenerSupport ls = listeners;
        boolean timed = (ttl != TTL_NEVER || index != null);
        if (!timed && ls == null)
            return null;            // no deadlines, no listeners: nothing to do
        if (ls == null) {           // timed, no listeners: an immutable op can be shared
            long now = ticker.read();
            int d;
            if ((d = deadlineAt(ttl, now)) != 0)
                ensureIndex();
            return sharedOp(tickAt(now), d, keep);
        }
        WriteOp op = new WriteOp();
        op.ls = ls;
        op.key = key;
        op.keep = keep;
        if (timed) {
            long now = ticker.read();
            op.nowTick = tickAt(now);
            if ((op.deadline = deadlineAt(ttl, now)) != 0)
                ensureIndex();
        }
        return op;
    }

    /** References between two stripes of sharedOps: 64 B with compressed oops. */
    static final int SHARED_OP_STRIDE = 16;

    /**
     * A WriteOp for a timed write without listeners, reused by this
     * thread's stripe while the tick, deadline and KEEP_TTL flag match.
     *
     * <p>Why: a fresh op per timed write was garbage allocated between
     * consecutive TimedNodes, spreading the nodes over about twice the
     * memory; iterating a freshly filled TTL map then ran 2-3x slower than
     * the JDK map (architecture §15). Sharing is safe because an op with
     * ls == null is never written after this method publishes it: every
     * later write to an op (onWrite, onExpired, lockedHook, fail, the
     * event and mode-D fields) is reached only when ls != null, and its
     * key is read only on those paths. Several threads may use one op at
     * once; it is read-only to all of them.
     */
    private WriteOp sharedOp(int tick, int d, boolean keep) {
        WriteOp[] c;
        if ((c = sharedOps) == null) {
            int stripes = Math.min(16, Integer.highestOneBit(Math.max(1, NCPU - 1)) << 1);
            sharedOps = c = new WriteOp[stripes * SHARED_OP_STRIDE];   // a racing init loses a cache entry, nothing else
        }
        long off = ((long)((probe() & (c.length / SHARED_OP_STRIDE - 1)) * SHARED_OP_STRIDE)
                    << ASHIFT) + ABASE;
        WriteOp op = (WriteOp)U.getReferenceAcquire(c, off);
        if (op != null && op.nowTick == tick && op.deadline == d && op.keep == keep)
            return op;
        op = new WriteOp();
        op.nowTick = tick;
        op.deadline = d;
        op.keep = keep;
        U.putReferenceRelease(c, off, op);          // fields before the reference
        return op;
    }

    static final int INS = MapEvent.ENTRY_INSERTED,
                     UPD = MapEvent.ENTRY_UPDATED,
                     DEL = MapEvent.ENTRY_DELETED;

    /** Records the operation's own change (under the bin lock). */
    static void onWrite(WriteOp op, int type, Object oldV, Object newV) {
        if (op != null && op.ls != null) {
            op.type = type;
            op.oldV = oldV;
            op.newV = newV;
        }
    }

    /** Records that the operation removed or reused an expired entry. */
    static void onExpired(WriteOp op, Object oldV) {
        if (op != null && op.ls != null)
            op.expiredOld = oldV;
    }

    /**
     * Last statement inside every bin lock of a write: delivers to mode-A
     * listeners and (phase 2c) enqueues for mode D, so both see per-key
     * lock order.
     */
    private void lockedHook(WriteOp op) {
        ListenerSupport ls;
        if (op != null && (ls = op.ls) != null && ls.hasLocked && !op.firedLocked) {
            op.firedLocked = true;
            fireLocked(op);
        }
    }

    /**
     * setTabAt for a change of the bin's head inside its lock. The bin
     * lock is the head node: once a new head is published, another
     * thread can lock it and report on the same key, so under-lock
     * events of this operation are fired first.
     */
    private void unlinkHead(Node<K,V>[] tab, int i, Node<K,V> head, WriteOp op) {
        lockedHook(op);
        setTabAt(tab, i, head);
    }

    private void fireLocked(WriteOp op) {
        if (!buildEvents(op))
            return;
        ListenerSupport ls = op.ls;
        if (ls.hasUnderLock) {     // a listener Error is collected, never thrown under the lock
            if (op.e1 != null)
                fail(op, ListenerSupport.deliver(op.regs, Delivery.SYNC_UNDER_LOCK, op.e1));
            if (op.e2 != null)
                fail(op, ListenerSupport.deliver(op.regs, Delivery.SYNC_UNDER_LOCK, op.e2));
        }
        EventDispatcher d;
        if (ls.hasAsync && (d = dispatcher) != null &&
            ListenerSupport.any(op.regs, Delivery.ASYNC)) {
            // Mode D: enqueued under the lock, so one key's events are
            // queued in lock order; both events in one item (both or neither).
            int lane = d.laneFor(eventSeed, op.key);
            op.asyncLane = d.offer(lane, op) ? lane + 1 : -1;
        }
    }

    /** After the bin lock: mode-D wake-up or rejection, then mode B (flattened). */
    private void fireAfter(WriteOp op) {
        int a = op.asyncLane;
        if (a != 0) {
            op.asyncLane = 0;
            afterAsync(op, a);
        }
        if (op.ls.hasAfter && buildEvents(op))
            fail(op, ListenerSupport.deliverAfterLock(op.regs, op.e1, op.e2));
    }

    /**
     * Wakes the lane the events went to, or (lane full, decision D8)
     * counts them and calls rejectItem on every mode-D registration
     * that would have received them, on this thread, outside the lock.
     */
    private void afterAsync(WriteOp op, int a) {
        if (a > 0) {
            dispatcher.wake(a - 1);
            return;
        }
        rejectedEvents.add((op.e1 != null ? 1 : 0) + (op.e2 != null ? 1 : 0));
        for (ListenerSupport.Registration r : op.regs) {
            if (r.delivery == Delivery.ASYNC) {
                if (op.e1 != null)
                    fail(op, ListenerSupport.reject(r, op.e1));
                if (op.e2 != null)
                    fail(op, ListenerSupport.reject(r, op.e2));
            }
        }
    }

    /** Builds the operation's events once; false if there are none or no one matches. */
    private boolean buildEvents(WriteOp op) {
        if (!op.built) {
            op.built = true;
            if (op.expiredOld == null && op.type == 0)
                return false;
            ListenerSupport.Registration[] regs = op.ls.match(op.key);
            if (regs.length == 0)
                return false;
            op.regs = regs;
            @SuppressWarnings("unchecked") K k = (K)op.key;
            if (op.expiredOld != null) {
                @SuppressWarnings("unchecked") V ov = (V)op.expiredOld;
                op.e1 = new MapEvent<K,V>(this, DEL, k, ov, null, MapEvent.Cause.EXPIRED);
            }
            if (op.type != 0) {
                @SuppressWarnings("unchecked") V o = (V)op.oldV;
                @SuppressWarnings("unchecked") V nv = (V)op.newV;
                op.e2 = new MapEvent<K,V>(this, op.type, k, o, nv, MapEvent.Cause.EXPLICIT);
            }
        }
        return op.regs != null;
    }

    /**
     * New node: a TimedNode with deadline dl (set in the constructor, so
     * before the node is published), or a plain Node if dl is 0.
     */
    static <K,V> Node<K,V> newNode(int hash, K key, V val, int dl) {
        return (dl != 0) ? new TimedNode<K,V>(hash, key, val, null, dl)
                         : new Node<K,V>(hash, key, val);
    }

    /**
     * CAS x into an empty bin. When some listener is delivered under the
     * lock, x is locked before it becomes visible, so a later operation
     * on the same key (which must lock x) cannot report first.
     */
    private boolean insertIntoEmptyBin(Node<K,V>[] tab, int i, Node<K,V> x, WriteOp op) {
        ListenerSupport ls;
        if (op == null || (ls = op.ls) == null) {
            return casTabAt(tab, i, null, x);
        }
        if (!ls.hasLocked) {
            if (!casTabAt(tab, i, null, x))
                return false;
            onWrite(op, INS, null, x.val);
            return true;
        }
        synchronized (x) {
            if (!casTabAt(tab, i, null, x))
                return false;
            onWrite(op, INS, null, x.val);
            lockedHook(op);
            return true;
        }
    }

    /** Deadline for an update of a live entry whose current deadline is d. */
    static int updatedDeadline(WriteOp op, int d) {
        return (op == null) ? 0 : op.keep ? d : op.deadline;
    }

    /** Deadline for a new entry, or for an expired one being reused. */
    static int newDeadline(WriteOp op) {
        return (op == null) ? 0 : op.deadline;
    }

    /** True if node e is expired as seen by op. */
    static boolean expired(WriteOp op, Node<?,?> e) {
        return op != null && expiredAt(deadlineOf(e), op.nowTick);
    }

    /**
     * Sets e's deadline (before its new value, under the bin lock) with a
     * volatile store, skipping redundant writes. The volatile store orders
     * it before the later read of nextExpiry in file() (design §8.3).
     */
    static void setDeadline(TimedNode<?,?> e, int d) {
        if (e.deadline != d)
            U.putIntVolatile(e, DEADLINE, d);
    }

    /**
     * Under the bin lock: stores value v with deadline d in the existing
     * node e, and returns the node that now holds the mapping. e is in a
     * chain bin with predecessor pred (null: e heads bin i), or in a tree
     * bin (a TreeNode, which is always timed: pred is then unused).
     *
     * A plain Node cannot hold a deadline, so for d != 0 it is replaced by
     * a TimedNode copy with the new value: linked through pred.next, or,
     * for the head, through unlinkHead, which first fires this operation's
     * under-lock events (the new head is a new lock: another thread may
     * lock it and report on the same key as soon as it is published). The
     * caller must therefore record its events (onWrite/onExpired) BEFORE
     * calling this. For the head, the new value is first stored in the old
     * node itself, so that those under-lock listeners, like every other
     * under-lock listener, see the new value if they read the map (the old
     * node has no deadline: a reader that gets v from it only misses the
     * TTL for that instant, never sees an expired value). A reader that
     * already reached the old node may still return its old value, as with
     * any read racing a write; it never sees the entry twice or not at all,
     * since the copy takes the old node's place with the same next.
     */
    private Node<K,V> store(Node<K,V>[] tab, int i, Node<K,V> pred, Node<K,V> e,
                            V v, int d, WriteOp op) {
        if (e instanceof TimedNode<K,V> t) {
            setDeadline(t, d);              // deadline before value (see TimedNode.deadline)
            t.val = v;
            return t;
        }
        if (d == 0) {
            e.val = v;
            return e;
        }
        TimedNode<K,V> q = new TimedNode<K,V>(e.hash, e.key, v, e.next, d);
        if (pred != null)
            pred.next = q;                  // volatile: publishes q, fields set
        else {
            e.val = v;                      // under-lock listeners read the new value
            unlinkHead(tab, i, q, op);      // under-lock events first, then the new head
        }
        return q;
    }

    /**
     * Completes a write outside the bin lock: indexes the written node,
     * counts entries the write found expired, and runs maintenance if due.
     */
    private void afterWrite(WriteOp op, Node<K,V> written, int expiredFound) {
        if (op != null)             // tiny, always inlined
            afterTimedWrite(op, written, expiredFound);
    }

    private void afterTimedWrite(WriteOp op, Node<K,V> written, int expiredFound) {
        ExpiryIndex<K,V> x;
        ExpiryWheel<K,V> mine = null;
        int backlog = 0;
        if (op.nowTick != 0 && written != null && (x = index) != null &&
            written instanceof TimedNode<K,V> t) {
            mine = shardOf(x);
            backlog = file(t, mine);            // index before listeners run: they may throw Errors
        }
        if (op.ls != null)
            fireAfter(op);
        // A local, never op.failure: op may be a shared, read-only op (sharedOp).
        Throwable failure = op.failure;
        if (op.nowTick != 0 && (x = index) != null) {
            if (expiredFound != 0)
                x.expired.add(expiredFound);
            try {
                // Maintenance may expire other keys and rethrow their
                // listeners' Errors: keep this write's own failure, add those.
                if (backlog > INTAKE_BACKLOG)
                    awaitIntake(mine, op.nowTick);
                maybeDrain(x, op.nowTick);
            } catch (RuntimeException | Error ex) {
                failure = ListenerSupport.first(failure, ex);
            }
        }
        if (failure != null)                    // the write is complete: report the listener's Error
            rethrowListenerFailure(failure);
    }

    /**
     * Completes a write that atMaxSize() refused: the write's maintenance
     * (afterWrite), then the rejection's count and rejectItem calls
     * (rejectInsert). Both always run, even if the other throws; a failure
     * of either is rethrown after both. Returns null, the caller's result.
     */
    private V afterRejectedWrite(WriteOp op, Node<K,V> written, int expiredFound,
                                 K key, V value) {
        Throwable failure = null;
        try {
            afterWrite(op, written, expiredFound);
        } catch (RuntimeException | Error ex) {
            failure = ex;
        }
        try {
            rejectInsert(key, value);
        } catch (RuntimeException | Error ex) {
            failure = ListenerSupport.first(failure, ex);
        }
        if (failure != null)
            rethrowListenerFailure(failure);
        return null;
    }

    private ExpiryIndex<K,V> ensureIndex() {
        ExpiryIndex<K,V> x;
        if ((x = index) == null) {
            int n = expiryShards;
            ExpiryIndex<K,V> nx = new ExpiryIndex<K,V>((n > 0) ? n : defaultExpiryShards(), wheelSlots);
            if (U.compareAndSetReference(this, INDEX, null, nx)) {
                x = nx;
                CacheHooks h;
                if ((h = hooks) != null)
                    h.wheelCreated(this);
            }
            else
                x = index;
        }
        return x;
    }

    /** The thread probe, initialized if needed (as for counter cells). */
    static int probe() {
        int p;
        if ((p = getProbe()) == 0) {
            ThreadLocalRandom.current();     // force initialization
            p = getProbe();
        }
        return p;
    }

    /** This thread's shard (by its probe), created on first use. */
    final ExpiryWheel<K,V> shardOf(ExpiryIndex<K,V> x) {
        int i = (probe() >>> 24) & x.shardMask;     // high bits; low bits pick the stripe
        ExpiryWheel<K,V> w = x.shards.get(i);
        if (w == null) {
            ExpiryWheel<K,V> nw = new ExpiryWheel<K,V>(tickAt(ticker.read()), x);
            w = x.shards.compareAndExchange(i, null, nw);
            if (w == null)
                w = nw;
        }
        return w;
    }

    /**
     * Indexes n if it has a deadline and is not indexed yet, in this
     * thread's shard. Call after n is published in the table and its
     * deadline written. Racing callers are resolved by the CAS: n is filed
     * at most once, whichever shard they chose.
     *
     * @return the approximate number of nodes now waiting on the
     * caller's intake stripe, or 0 if n was not pushed
     */
    final int file(Node<K,V> n) {
        ExpiryIndex<K,V> x;
        if (n instanceof TimedNode<K,V> t && t.deadline != 0 && t.nextExpiry == null &&
            (x = index) != null)
            return file(t, shardOf(x));
        return 0;                   // a plain node has no deadline: nothing to index
    }

    /** As file(n), into shard w. */
    private int file(TimedNode<K,V> t, ExpiryWheel<K,V> w) {
        if (t.deadline != 0 && t.nextExpiry == null &&
            U.compareAndSetReference(t, NEXTEXPIRY, null, EXPIRY_END))   // t is a TimedNode
            return w.push(t);
        return 0;
    }

    /**
     * Back-pressure (design §9.5): the caller's intake stripe in shard w
     * holds more than INTAKE_BACKLOG nodes, so writers are outpacing that
     * shard's drainer and its intake would grow without bound. Runs a drain
     * of w (which empties every stripe of w) or, if another thread is
     * draining w, yields until it finishes. Called outside any bin lock;
     * the wait is capped at INTAKE_WAIT_NANOS so that a drainer blocked on
     * a lock the caller holds (a listener writing under an outer bin lock)
     * cannot deadlock with it. A thread inside a drain never waits.
     */
    private void awaitIntake(ExpiryWheel<K,V> w, int nowTick) {
        if (w == null || isDraining())
            return;
        long start = 0L;
        for (;;) {
            int s = w.drainStatus;
            if (s != DRAIN_PROCESSING) {
                if (claimAndDrain(w, s, nowTick, true) >= 0)
                    return;
            }
            else if (start == 0L)
                start = System.nanoTime();
            else if (System.nanoTime() - start > INTAKE_WAIT_NANOS)
                return;
            Thread.yield();
        }
    }

    /**
     * Drainer: removes n from the index ("clear, then re-check", design
     * §8.3). A writer that set a deadline meanwhile either sees the
     * cleared link and files n itself, or is seen here.
     */
    private void unindex(TimedNode<K,V> n) {
        n.nextExpiry = null;                         // volatile store, then
        if (U.getIntVolatile(n, DEADLINE) != 0)      // volatile load
            file(n);
    }

    /** True if shard w should be drained at nowTick (lag: callerDrainLag). */
    private static boolean drainDue(ExpiryWheel<?,?> w, int s, int nowTick, int lag) {
        return s != DRAIN_PROCESSING &&
            (lag == 0 ? (s == DRAIN_REQUIRED || nowTick > w.lastDrainedTick)
                      : (nowTick - w.lastDrainedTick >= lag));      // timekeeper fallback
    }

    /**
     * A writer's maintenance (after its bin lock is released): at most one
     * batch of due entries and at most one drain per call. A thread already
     * inside a drain does neither.
     *
     * Usually (three calls in four) it looks only at its own shard: each
     * shard field read here is a cache line that other threads write, and
     * reading every shard on every write took half the time of 16 inserting
     * threads. One call in four scans all shards from a random start
     * instead. Without that, a writer whose own shard always has work would
     * never reach the others, and a shard nobody writes to any more would
     * keep its expired entries (without a timekeeper) for good; with it,
     * every shard with work is reached with probability at least 1/4 per
     * call of any writer. The randomness is the thread's own: no shared
     * counter.
     */
    private void maybeDrain(ExpiryIndex<K,V> x, int nowTick) {
        final int m = x.shardMask, lag = callerDrainLag;
        int r = (m == 0) ? 1 : ThreadLocalRandom.current().nextInt();
        if ((r & 3) != 0) {                     // usual path: this thread's own shard only
            ExpiryWheel<K,V> w = x.shards.get((probe() >>> 24) & m);
            int s;
            if (w == null)
                return;
            if (w.due != null) {                // due keys waiting: take a share
                if (isDraining())
                    return;
                helpExpire(w);
            }
            if (drainDue(w, s = w.drainStatus, nowTick, lag) && !isDraining())
                claimAndDrain(w, s, nowTick, true);
            return;
        }
        final int start = (r >>> 2) & m;        // every shard, from a random start
        if (isDraining())
            return;
        for (int k = 0; k <= m; ++k) {
            ExpiryWheel<K,V> w = x.shards.get((start + k) & m);
            if (w != null && w.due != null) {
                helpExpire(w);
                break;
            }
        }
        for (int k = 0; k <= m; ++k) {
            ExpiryWheel<K,V> w = x.shards.get((start + k) & m);
            int s;
            if (w != null && drainDue(w, s = w.drainStatus, nowTick, lag) &&
                claimAndDrain(w, s, nowTick, true) >= 0)
                return;
        }
    }

    /**
     * Maintenance offered by a read (an expired hit, size(), isEmpty(),
     * mappingCount()): at most once per tick per shard, one shard per call,
     * and only its lock-free part (intake transfer, wheel walk, hand-off of
     * due nodes, compaction). It never removes an entry, because removal
     * locks a bin and a reader may hold a bin lock itself: the JDK contract
     * lets compute functions read the map, and under-lock listeners do too.
     * Two such readers removing entries in each other's bins deadlocked
     * (design §9.1). What it hands off is removed by the next write, the
     * timekeeper or expireNow(). Like maybeDrain, it usually looks only at
     * its own shard, and one time in four at every shard.
     */
    private void drainOnRead(ExpiryIndex<K,V> x, int nowTick) {
        final int m = x.shardMask, lag = callerDrainLag;
        int r = (m == 0) ? 1 : ThreadLocalRandom.current().nextInt();
        final int start = ((r & 3) != 0) ? (probe() >>> 24) & m : (r >>> 2) & m;
        final int n = ((r & 3) != 0) ? 1 : m + 1;   // shards to look at
        for (int k = 0; k < n; ++k) {
            ExpiryWheel<K,V> w = x.shards.get((start + k) & m);
            int s;
            if (w != null && (s = w.drainStatus) != DRAIN_PROCESSING &&
                (lag == 0 ? nowTick > w.lastDrainedTick : nowTick - w.lastDrainedTick >= lag)) {
                if (!isDraining())
                    claimAndDrain(w, s, nowTick, false);
                return;
            }
        }
    }

    /**
     * Claims shard w (status s -> PROCESSING) and runs one budgeted drain;
     * with expire false it removes no entry (drainOnRead). Returns 1 if the
     * drain finished, 0 if it left due work, -1 if another thread claimed
     * the shard first.
     */
    private int claimAndDrain(ExpiryWheel<K,V> w, int s, int nowTick, boolean expire) {
        if (!U.compareAndSetInt(w, DRAINSTATUS, s, DRAIN_PROCESSING))
            return -1;
        boolean done = false;
        try {
            done = drain(w, nowTick, drainNodeBudget, drainTimeBudget, expire);
        } finally {
            w.drainStatus = done ? DRAIN_IDLE : DRAIN_REQUIRED;
        }
        return done ? 1 : 0;
    }

    /**
     * One timekeeper pass over this map (design §11.3): drains each shard
     * in which a tick passed or a previous drain left work, unless another
     * thread is draining it.
     *
     * @return true if due work is left (the timekeeper loops again)
     */
    final boolean timekeeperDrain() {
        ExpiryIndex<K,V> x;
        if ((x = index) == null)
            return false;
        int nowTick = tickAt(ticker.read());
        boolean more = false;
        for (int i = 0; i <= x.shardMask; ++i) {
            ExpiryWheel<K,V> w = x.shards.get(i);
            int s;
            if (w == null || (s = w.drainStatus) == DRAIN_PROCESSING ||
                (s != DRAIN_REQUIRED && nowTick <= w.lastDrainedTick))
                continue;
            if (claimAndDrain(w, s, nowTick, true) == 0)
                more = true;
        }
        return more;
    }

    /** The tick for read-side expiry checks: the cached one if a timekeeper runs. */
    final int tickForRead() {
        TickClock c;
        return ((c = cachedClock) != null) ? c.tick : tickAt(ticker.read());
    }

    /** Longest a destroy (or the factory's close) waits for queued mode-D events. */
    static final long DESTROY_FLUSH_NANOS = 5_000_000_000L;

    /**
     * For CacheFactory: clears without per-entry events, tells listeners
     * once (cacheDestroyed), and drops them. Queued mode-D events are
     * first waited for (up to 5 s) if waitForQueued, or discarded if
     * discardQueued; with neither (close(), which flushed once for all
     * caches) they are left to the dispatcher.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    final void destroy(boolean waitForQueued, boolean discardQueued) {
        if (discardQueued)
            eventsDiscarded = true;              // before anything else: stop async delivery
        ListenerSupport ls = listeners;
        listeners = null;
        clearSilently();
        if (ls != null) {
            EventDispatcher d;
            if (waitForQueued && ls.hasAsync && (d = dispatcher) != null)
                d.flush(DESTROY_FLUSH_NANOS);    // queued events first, then cacheDestroyed
            Throwable failure = null;
            for (ListenerSupport.Registration r : ls.everyone()) {
                try {
                    ((MapListener)r.listener).cacheDestroyed(this);
                } catch (RuntimeException ex) {
                    ListenerSupport.LOG.log(System.Logger.Level.WARNING,
                        "MapListener " + r.listener + " failed in cacheDestroyed", ex);
                } catch (Error err) {       // the other listeners are still told
                    failure = ListenerSupport.first(failure, err);
                }
            }
            if (failure != null)
                rethrowListenerFailure(failure);
        }
    }

    /** Gated, lock-free maintenance for size(), isEmpty() and mappingCount() (drainOnRead). */
    private void drainIfDue() {
        ExpiryIndex<K,V> x;
        if ((x = index) != null)
            drainOnRead(x, tickAt(ticker.read()));
    }

    /**
     * Waits until this thread owns shard w; returns the previous status, or
     * -1 without waiting if this thread is inside a drain (of any shard of
     * any map: a listener called back into a map during a drain). Waiting
     * there could close a cycle of drains waiting for each other.
     */
    private static int acquireDrain(ExpiryWheel<?,?> w) {
        if (isDraining())
            return -1;
        for (int spins = 0;; ++spins) {
            int s = w.drainStatus;
            if (s != DRAIN_PROCESSING &&
                U.compareAndSetInt(w, DRAINSTATUS, s, DRAIN_PROCESSING))
                return s;
            if ((spins & 63) == 63)
                Thread.yield();
            else
                Thread.onSpinWait();
        }
    }

    /**
     * Drainer: moves every intake node into its wheel slot; a node whose
     * deadline is at or before the last drained tick goes onto the
     * overdue list, which every drain processes first.
     */
    private void transferIntake(ExpiryWheel<K,V> w) {
        final TimedNode<K,V> END = expiryEnd();
        final TimedNode<K,V>[] slots = w.slots;
        final int mask = slots.length - 1;
        final int last = w.lastDrainedTick;
        for (IntakeHead h : w.intake) {
            if (h.head == null)
                continue;
            @SuppressWarnings("unchecked")
            TimedNode<K,V> n = (TimedNode<K,V>)U.getAndSetReference(h, INTAKEHEAD, null);
            h.pending = 0;                     // racing pushes may be undercounted once
            while (n != null && n != END) {
                TimedNode<K,V> next = n.nextExpiry;
                int d = n.deadline;
                if (d == 0)
                    unindex(n);
                else if (d <= last) {
                    TimedNode<K,V> o = w.overdue;
                    n.nextExpiry = (o == null) ? END : o;
                    w.overdue = n;
                    ++w.indexed;
                }
                else {
                    int i = d & mask;
                    TimedNode<K,V> s = slots[i];
                    n.nextExpiry = (s == null) ? END : s;
                    slots[i] = n;
                    ++w.indexed;
                }
                w.compactCredit += 2;          // compaction must outpace the inflow
                n = next;
            }
        }
    }

    /**
     * Drainer: transfers the intake, then processes the slots of every
     * tick up to nowTick: drops nodes without a deadline, re-files those
     * not yet due, and expires the rest by key. Stops when either budget
     * runs out (timeBudget <= 0: no time limit). Records the number
     * expired in w.lastDrainExpired. With expire false, due nodes are
     * only handed off (w.due) and no bin lock is taken (drainOnRead).
     *
     * @return true if all due slots were processed and nothing is left to expire
     */
    private boolean drain(ExpiryWheel<K,V> w, int nowTick,
                          int nodeBudget, long timeBudget, boolean expire) {
        final long start = (timeBudget > 0L) ? ticker.read() : 0L;
        int expiredN = 0;
        boolean done = false;
        final int[] draining = DRAINING.get();
        ++draining[0];                        // this thread now never waits for a drain (DRAINING)
        try {
            boolean walked = walkWheel(w, nowTick, nodeBudget, timeBudget, start);
            handOff(w);                       // the partly filled batch
            if (expire)
                expiredN = expireDue(w, timeBudget, start);
            boolean compacted = compact(w, nodeBudget, timeBudget, start);
            done = walked && compacted && w.due == null;
            return done;
        } finally {
            --draining[0];
            w.indexedPublished = w.indexed;   // for the other shards' compaction trigger
            ++w.drainRuns;
            w.lastDrainExpired = expiredN;
        }
    }

    /**
     * Drainer: transfers the intake, then walks the slots of every tick up
     * to nowTick: drops nodes without a deadline, re-files those not yet
     * due, and hands due ones to w.due (in batches) for expireKey. Stops
     * when either budget runs out.
     *
     * @return true if all due slots were walked
     */
    private boolean walkWheel(ExpiryWheel<K,V> w, int nowTick,
                              int nodeBudget, long timeBudget, long start) {
        final TimedNode<K,V> END = expiryEnd();
        final TimedNode<K,V>[] slots = w.slots;
        final int mask = slots.length - 1;
        int visited = 0;
        {
            transferIntake(w);       // O(1) per node, no locks; not budgeted
            for (TimedNode<K,V> r = w.overdue; r != null && r != END; ) {
                if (visited >= nodeBudget ||
                    (timeBudget > 0L && (visited & 15) == 15 &&
                     ticker.read() - start > timeBudget)) {
                    w.overdue = r;
                    ++w.budgetExhausted;
                    return false;
                }
                ++visited;
                TimedNode<K,V> next = r.nextExpiry;
                int d = r.deadline;
                if (d == 0)
                    { unindex(r); --w.indexed; }
                else if (d > nowTick) {              // extended meanwhile
                    int j = d & mask;
                    TimedNode<K,V> s = slots[j];
                    r.nextExpiry = (s == null) ? END : s;
                    slots[j] = r;
                }
                else {
                    r.nextExpiry = null;             // un-index, then validate by key
                    toDue(w, r, nowTick);
                }
                r = next;
            }
            w.overdue = null;
            int last = w.lastDrainedTick;
            int from = last + 1;
            if (nowTick - from >= slots.length)   // one revolution covers every slot
                from = nowTick - slots.length + 1;
            for (int t = from; t <= nowTick; ++t) {
                int i = t & mask;
                TimedNode<K,V> r = slots[i];
                slots[i] = null;
                TimedNode<K,V> same = null;            // re-filed into this slot
                while (r != null && r != END) {
                    if (visited >= nodeBudget ||
                        (timeBudget > 0L && (visited & 15) == 15 &&
                         ticker.read() - start > timeBudget)) {
                        // out of budget: put the rest back, resume at tick t
                        slots[i] = r;
                        while (same != null && same != END) {
                            TimedNode<K,V> nx = same.nextExpiry;
                            same.nextExpiry = slots[i];
                            slots[i] = same;
                            same = nx;
                        }
                        w.lastDrainedTick = t - 1;
                        ++w.budgetExhausted;
                        return false;
                    }
                    ++visited;
                    TimedNode<K,V> next = r.nextExpiry;
                    int d = r.deadline;
                    if (d == 0)
                        { unindex(r); --w.indexed; }
                    else if (d > nowTick) {        // moved or beyond this revolution
                        int j = d & mask;
                        if (j == i) {
                            r.nextExpiry = (same == null) ? END : same;
                            same = r;
                        }
                        else {
                            TimedNode<K,V> s = slots[j];
                            r.nextExpiry = (s == null) ? END : s;
                            slots[j] = r;
                        }
                    }
                    else {
                        r.nextExpiry = null;       // un-index, then validate by key
                        toDue(w, r, nowTick);
                    }
                    r = next;
                }
                if (same != null)
                    slots[i] = same;
            }
            if (nowTick > last)
                w.lastDrainedTick = nowTick;
            return true;
        }
    }

    /**
     * Drainer: drops index references that can no longer expire anything
     * (design §9.4, "index compaction"). Removal does not unlink a node
     * from the wheel (the lists are singly linked and owned by the
     * drainer), so a removed node, with its key and value, stays indexed
     * until its deadline: under put/remove churn with long TTLs the index
     * would grow with the removal rate times the TTL. Once the index holds
     * more than twice the entry count plus a slack (at least one wheel
     * revolution of slots), this sweeps every slot, one budgeted step per
     * drain, and unlinks each node that has no deadline, whose key is
     * absent, or whose key maps to another node that is indexed itself or
     * has no deadline. It keeps live nodes and the originals that stand in
     * for an unindexed copy made by transfer/treeify (expireKey resolves
     * those by key). A sweep costs O(index + slots) and starts only after
     * at least that much garbage, so it is O(1) amortized per removal.
     *
     * A step may visit nodeBudget nodes plus a credit of two per node the
     * intake moved since the last step, and the credit is exempt from the
     * time budget. Without it a sweep can stall: new nodes with the same
     * TTL all go to the head of one slot, a step inside that slot resumes
     * near the head, and with more than nodeBudget arrivals per drain it
     * never reaches the slot's end while the index grows without bound
     * (the stress test found 76 M nodes for 10 k entries). The credit
     * costs the same order as the intake transfer, which is unbudgeted.
     *
     * @return true if no sweep is left in progress
     */
    private boolean compact(ExpiryWheel<K,V> w, int nodeBudget,
                            long timeBudget, long start) {
        final TimedNode<K,V>[] slots = w.slots;
        final long credit = w.compactCredit;
        w.compactCredit = 0L;                  // spent by this step (or not needed)
        int i = w.compactSlot;
        if (i < 0) {
            // Sweep when the whole index (all shards) holds more than twice
            // the entries plus a slack per shard, and this shard has grown by
            // a slack since its last sweep. The second test stops a shard
            // with little garbage from sweeping again and again while the
            // garbage sits in another shard that has not swept yet.
            //
            // A shard that alone holds more than twice the entries plus a
            // slack always sweeps: at most `live` of its nodes can be live, so
            // more than half are garbage, whatever its growth. Without this, a
            // shard that swept at a high level (sweptAt) would never sweep again
            // after most entries were removed: removed nodes stay counted in
            // indexed, so indexed never rises above sweptAt, and the dead nodes
            // (keys and values) would stay reachable until their deadlines.
            // With one shard this is exactly the single-wheel rule.
            long live = Math.max(sumCount(), 0L);
            long slack = Math.max(slots.length, COMPACT_SLACK);
            boolean ownOver = w.indexed > 2L * live + slack;
            if (!ownOver &&
                (w.indexed - w.sweptAt <= slack ||
                 w.owner.indexedTotal(w) <= 2L * live + slack * w.owner.shardsInUse()))
                return true;
            i = 0;
            w.compactSkip = 0;
            ++w.compactions;
        }
        final TimedNode<K,V> END = expiryEnd();
        final long limit = nodeBudget + credit;
        long visited = 0L;
        for (; i < slots.length; ++i) {
            TimedNode<K,V> pred = null, r = slots[i];
            int pos = 0;                       // kept nodes before r
            for (int s = w.compactSkip; s > 0 && r != null && r != END; --s, ++pos) {
                pred = r;                      // validated by the previous step
                r = r.nextExpiry;
            }
            w.compactSkip = 0;
            ++visited;                         // the slot itself
            while (r != null && r != END) {
                if (visited >= limit ||
                    (timeBudget > 0L && visited > credit && (visited & 15) == 15 &&
                     ticker.read() - start > timeBudget)) {
                    if (slots[i] == END)
                        slots[i] = null;
                    w.compactSlot = i;
                    w.compactSkip = pos;
                    ++w.budgetExhausted;
                    return false;
                }
                ++visited;
                TimedNode<K,V> next = r.nextExpiry;
                int d = r.deadline;
                Node<K,V> p;                   // the key's live node: may be plain
                boolean garbage = d == 0 ||
                    (p = findNode(r.hash, r.key)) == null ||
                    (p != r && (!(p instanceof TimedNode<K,V> q) ||   // plain: never expires
                                q.nextExpiry != null || q.deadline == 0));
                if (garbage) {
                    if (pred == null)
                        slots[i] = next;
                    else
                        pred.nextExpiry = next;
                    --w.indexed;
                    ++w.compacted;
                    if (d == 0)
                        unindex(r);                // re-files r if a deadline was set meanwhile
                    else
                        r.nextExpiry = null;       // unreachable from the table: never re-filed
                }
                else {
                    pred = r;
                    ++pos;
                }
                r = next;
            }
            if (slots[i] == END)
                slots[i] = null;
        }
        w.compactSlot = -1;
        w.sweptAt = w.indexed;                 // what this shard holds after its sweep
        return true;
    }

    /** A batch of due nodes handed off for expireKey, with the tick they were found due at. */
    static final class DueBatch {
        static final int SIZE = 64;
        final TimedNode<?,?>[] nodes = new TimedNode<?,?>[SIZE];
        final int nowTick;
        int n;
        DueBatch next;                      // stack link, set before the push CAS
        DueBatch(int nowTick) { this.nowTick = nowTick; }
    }

    /** Drainer: adds a due node to the batch being filled; publishes full batches. */
    private void toDue(ExpiryWheel<K,V> w, TimedNode<K,V> r, int nowTick) {
        --w.indexed;                        // r has left the wheel
        DueBatch b = w.filling;
        if (b != null && b.nowTick != nowTick) {
            handOff(w);                     // never drop a partly filled batch
            b = null;
        }
        if (b == null)
            w.filling = b = new DueBatch(nowTick);
        b.nodes[b.n++] = r;
        if (b.n == DueBatch.SIZE)
            handOff(w);
    }

    /** Drainer: publishes the batch being filled, if any. */
    private void handOff(ExpiryWheel<K,V> w) {
        DueBatch b = w.filling;
        if (b == null || b.n == 0)
            return;
        w.filling = null;
        for (DueBatch h;;) {
            b.next = h = w.due;
            if (U.compareAndSetReference(w, DUE, h, b))
                return;
        }
    }

    /** Pops one batch, or null. Any thread. */
    private DueBatch popDue(ExpiryWheel<K,V> w) {
        for (DueBatch h;;) {
            if ((h = w.due) == null)
                return null;
            if (U.compareAndSetReference(w, DUE, h, h.next))
                return h;
        }
    }

    /** Expires one batch's nodes by key; returns the number removed. Any thread. */
    @SuppressWarnings("unchecked")
    private int expireBatch(ExpiryWheel<K,V> w, DueBatch b) {
        int removed = 0;
        var failure = new Throwable[1];     // a listener Error: rethrown after the whole batch
        try {
            for (int i = 0; i < b.n; i++)
                if (expireKey((TimedNode<K,V>)b.nodes[i], b.nowTick, failure))
                    ++removed;
        } finally {
            if (removed != 0)
                w.expired.add(removed);
        }
        if (failure[0] != null)
            rethrowListenerFailure(failure[0]);
        return removed;
    }

    /**
     * Drainer: expires handed-off batches (its own and earlier drains')
     * until none is left or the time budget runs out; writers pop
     * batches concurrently (helpExpire).
     */
    private int expireDue(ExpiryWheel<K,V> w, long timeBudget, long start) {
        int n = 0;
        for (DueBatch b; (b = popDue(w)) != null; ) {
            n += expireBatch(w, b);
            if (timeBudget > 0L && ticker.read() - start > timeBudget) {
                if (w.due != null)
                    ++w.budgetExhausted;
                break;
            }
        }
        return n;
    }

    /**
     * A writer's share of expiry: if due batches are waiting, expire one
     * (at most DueBatch.SIZE keys). This bounds the backlog when writers
     * insert faster than one drainer can expire, without blocking anyone.
     */
    private void helpExpire(ExpiryWheel<K,V> w) {
        DueBatch b = popDue(w);
        if (b != null)
            expireBatch(w, b);
    }

    /**
     * Removes the live entry for r's key if it has expired at nowTick.
     * r may be a stale copy (transfer, treeify): the bin is searched by
     * key under its lock. A live, unexpired entry is (re)indexed. A
     * listener Error is added to failure[0], never thrown: the caller
     * finishes its batch first.
     *
     * @return true if an entry was removed
     */
    private boolean expireKey(Node<K,V> r, int nowTick, Throwable[] failure) {
        final K key = r.key;
        final int hash = r.hash;
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh;
            if (tab == null || (n = tab.length) == 0 ||
                (f = tabAt(tab, i = (n - 1) & hash)) == null)
                return false;
            if ((fh = f.hash) == MOVED) {
                tab = ((ForwardingNode<K,V>)f).nextTable;
                continue;
            }
            if (fh == RESERVED)     // empty bin being computed: the key is absent
                return false;
            if (Thread.holdsLock(f)) {
                // This thread is inside a compute on this very bin (its
                // function read the map and triggered the drain). The
                // monitor is reentrant, so changing the bin now would
                // corrupt that compute: re-queue r for a later drain.
                file(r);
                return false;
            }
            Node<K,V> live = null;
            boolean removed = false, validated = false;
            WriteOp op = null;
            ListenerSupport ls = listeners;
            if (ls != null) {
                op = new WriteOp();
                op.ls = ls;
                op.key = key;
            }
            synchronized (f) {
                if (tabAt(tab, i) == f) {
                    validated = true;
                    if (fh >= 0) {
                        for (Node<K,V> e = f, pred = null; e != null;
                             pred = e, e = e.next) {
                            K ek;
                            if (e.hash == hash &&
                                ((ek = e.key) == key || key.equals(ek))) {
                                if (expiredAt(deadlineOf(e), nowTick)) {
                                    onExpired(op, e.val);
                                    if (pred != null)
                                        pred.next = e.next;
                                    else
                                        unlinkHead(tab, i, e.next, op);
                                    removed = true;
                                }
                                else
                                    live = e;
                                break;
                            }
                        }
                    }
                    else if (f instanceof TreeBin) {
                        TreeBin<K,V> t = (TreeBin<K,V>)f;
                        TreeNode<K,V> root, p;
                        if ((root = t.root) != null &&
                            (p = root.findTreeNode(hash, key, null)) != null) {
                            if (expiredAt(deadlineOf(p), nowTick)) {
                                onExpired(op, p.val);
                                if (t.removeTreeNode(p))
                                    unlinkHead(tab, i, untreeify(t.first), op);
                                removed = true;
                            }
                            else
                                live = p;
                        }
                    }
                    lockedHook(op);
                }
            }
            if (validated) {
                if (op != null)
                    fireAfter(op);
                if (removed)
                    addCount(-1L, -1);
                else if (live != null)
                    file(live);
                if (op != null && op.failure != null)
                    failure[0] = ListenerSupport.first(failure[0], op.failure);
                return removed;
            }
        }
    }

    /**
     * Finds the node for key in the table (no expiry check), or null.
     */
    final Node<K,V> findNode(Object key) {
        return findNode(spread(key.hashCode()), key);
    }

    /** As findNode(key), for a key whose spread hash is h. */
    final Node<K,V> findNode(int h, Object key) {
        Node<K,V>[] tab; Node<K,V> e; int n, eh; K ek;
        if ((tab = table) != null && (n = tab.length) > 0 &&
            (e = tabAt(tab, (n - 1) & h)) != null) {
            if ((eh = e.hash) == h) {
                if ((ek = e.key) == key || (ek != null && key.equals(ek)))
                    return e;
            }
            else if (eh < 0)
                return e.find(h, key);
            while ((e = e.next) != null) {
                if (e.hash == h &&
                    ((ek = e.key) == key || (ek != null && key.equals(ek))))
                    return e;
            }
        }
        return null;
    }

    // Public expiry API

    /**
     * Maps key to value with the given time-to-live, counted from now.
     *
     * @param ttl a positive TTL; {@link #EXPIRY_NEVER}; {@link #KEEP_TTL}
     *        to keep an existing entry's deadline; or zero/negative,
     *        meaning already expired: nothing is inserted and an existing
     *        entry is removed
     * @return the previous value, or null if there was no live mapping
     * @throws NullPointerException if any argument is null
     */
    public V put(K key, V value, Duration ttl) {
        return putVal(key, value, false, ttlCode(ttl));
    }

    /**
     * As {@link #putIfAbsent(Object, Object)}, giving a new entry the
     * given TTL. An expired entry counts as absent. With a zero or
     * negative TTL nothing is inserted.
     *
     * @return the current live value, or null if there was none
     * @throws NullPointerException if any argument is null
     */
    public V putIfAbsent(K key, V value, Duration ttl) {
        return putVal(key, value, true, ttlCode(ttl));
    }

    /**
     * As {@link #replace(Object, Object)}, with the given TTL for the
     * replaced entry. A zero or negative TTL removes the entry.
     *
     * @throws NullPointerException if any argument is null
     */
    public V replace(K key, V value, Duration ttl) {
        if (key == null || value == null)
            throw new NullPointerException();
        return replaceNode(key, value, null, ttlCode(ttl));
    }

    /**
     * As {@link #replace(Object, Object, Object)}, with the given TTL for
     * the replaced entry. A zero or negative TTL removes the entry.
     *
     * @throws NullPointerException if any argument is null
     */
    public boolean replace(K key, V oldValue, V newValue, Duration ttl) {
        if (key == null || oldValue == null || newValue == null)
            throw new NullPointerException();
        return replaceNode(key, newValue, oldValue, ttlCode(ttl)) != null;
    }

    /**
     * Returns the remaining time-to-live of key's live entry (rounded up
     * to the expiry tick), {@link #EXPIRY_NEVER} if it never expires, or
     * null if there is no live entry.
     *
     * @throws NullPointerException if key is null
     */
    public Duration getTtl(Object key) {
        Node<K,V> p;
        if ((p = findNode(key)) == null)
            return null;
        if (p.val == null)
            return null;
        int d = deadlineOf(p);
        if (d == 0)
            return EXPIRY_NEVER;
        // expired as get() decides (the cached tick on a factory cache), so that
        // getTtl never reports gone an entry that a following get still returns
        if (tickForRead() >= d)
            return null;
        long now = ticker.read();
        return Duration.ofNanos(Math.max(1L, tickStart(d) - now));
    }

    /**
     * Changes the time-to-live of key's live entry without changing its
     * value. A zero or negative TTL expires the entry now (it is
     * removed); {@link #KEEP_TTL} changes nothing.
     *
     * @return true if a live entry was found
     * @throws NullPointerException if any argument is null
     */
    public boolean setTtl(K key, Duration ttl) {
        if (key == null)
            throw new NullPointerException();
        long code = ttlCode(ttl);
        if (code == TTL_EXPIRED) {
            Node<K,V> p = findNode(key);
            if (p == null)
                return false;
            V v = p.val;
            return v != null && removeAsExpired(key);
        }
        WriteOp op = beginWrite(key, code);
        if (op == null)            // EXPIRY_NEVER in a map without TTLs: nothing to clear
            return get(key) != null;
        int hash = spread(key.hashCode());
        Node<K,V> written = null;
        boolean found = false;
        int expiredFound = 0;
        for (Node<K,V>[] tab = table;;) {
            Node<K,V> f; int n, i, fh;
            if (tab == null || (n = tab.length) == 0 ||
                (f = tabAt(tab, i = (n - 1) & hash)) == null)
                break;
            else if ((fh = f.hash) == MOVED)
                tab = helpTransfer(tab, f);
            else {
                boolean validated = false;
                synchronized (f) {
                    if (tabAt(tab, i) == f) {
                        Node<K,V> p = null, pred = null;
                        if (fh >= 0) {
                            validated = true;
                            for (Node<K,V> e = f; e != null; pred = e, e = e.next) {
                                K ek;
                                if (e.hash == hash &&
                                    ((ek = e.key) == key || key.equals(ek))) {
                                    p = e;
                                    break;
                                }
                            }
                        }
                        else if (f instanceof TreeBin) {
                            validated = true;
                            TreeNode<K,V> r;
                            if ((r = ((TreeBin<K,V>)f).root) != null)
                                p = r.findTreeNode(hash, key, null);
                        }
                        else if (f instanceof ReservationNode)
                            throw new IllegalStateException("Recursive update");
                        if (p != null) {
                            if (!expired(op, p)) {
                                found = true;
                                if (!op.keep)               // same value; a plain node gets a TimedNode copy
                                    written = store(tab, i, pred, p, p.val, op.deadline, op);
                            }
                            else {
                                // Expired by this write's (real) clock: remove it now, as
                                // every other write does. Left in place, a later read on a
                                // factory's cached tick, which runs slightly behind, could
                                // still see the entry this call reported as gone.
                                expiredFound = 1;
                                onExpired(op, p.val);
                                if (fh >= 0) {
                                    if (pred != null)
                                        pred.next = p.next;
                                    else
                                        unlinkHead(tab, i, p.next, op);
                                }
                                else {
                                    TreeBin<K,V> t = (TreeBin<K,V>)f;
                                    if (t.removeTreeNode((TreeNode<K,V>)p))
                                        unlinkHead(tab, i, untreeify(t.first), op);
                                }
                            }
                        }
                        lockedHook(op);
                    }
                }
                if (validated)
                    break;
            }
        }
        if (expiredFound != 0)
            addCount(-1L, -1);
        afterWrite(op, written, expiredFound);
        return found;
    }

    /** Removes key's live entry, counting it as expired (TTL <= 0). */
    private boolean removeAsExpired(Object key) {
        return removeExpiredReturning(key) != null;
    }

    /**
     * Returns this map's default time-to-live, or {@link #EXPIRY_NEVER}.
     */
    public Duration defaultTtl() {
        return (defaultTtl == TTL_NEVER) ? EXPIRY_NEVER : Duration.ofNanos(defaultTtl);
    }

    /**
     * Removes every entry whose deadline has passed, on this thread
     * (Coherence evict(), Caffeine cleanUp()). Waits for a concurrent
     * drain to finish first, so it must not be called from a compute
     * function or a {@link Delivery#SYNC_UNDER_LOCK} listener: the drain
     * may be waiting for the bin lock that caller holds.
     *
     * @return the number of entries removed by this call's drain
     */
    public int expireNow() {
        return expireNow(Integer.MAX_VALUE);
    }

    /**
     * As {@link #expireNow()}, visiting at most budget index nodes in each
     * of the map's expiry shards (one per four CPUs, at least one); the
     * rest is left for later calls.
     *
     * @return the number of entries removed
     * @throws IllegalArgumentException if budget is not positive
     */
    public int expireNow(int budget) {
        if (budget <= 0)
            throw new IllegalArgumentException();
        ExpiryIndex<K,V> x;
        if ((x = index) == null)
            return 0;
        int removed = 0;
        for (int i = 0; i <= x.shardMask; ++i) {   // one shard at a time, never two
            ExpiryWheel<K,V> w = x.shards.get(i);
            if (w == null || acquireDrain(w) < 0)
                continue;                  // absent, or called from a listener inside a drain
            boolean done = false;
            try {
                done = drain(w, tickAt(ticker.read()), budget, 0L, true);
                removed += w.lastDrainExpired;
            } finally {
                w.drainStatus = done ? DRAIN_IDLE : DRAIN_REQUIRED;
            }
        }
        return removed;
    }

    /**
     * Returns how long until the earliest indexed entry may be due, for
     * scheduling {@link #expireNow()}: 0 if work is due now, or
     * {@code Long.MAX_VALUE} if nothing is indexed. The answer may be
     * early (an entry far in the future can share a wheel slot with a
     * nearer tick), never late. Never waits: while another thread runs
     * maintenance it returns 0.
     *
     * @throws NullPointerException if unit is null
     */
    public long nextExpiryDelay(TimeUnit unit) {
        if (unit == null)
            throw new NullPointerException();
        ExpiryIndex<K,V> x;
        if ((x = index) == null)
            return Long.MAX_VALUE;
        // Never wait for a drain: the caller may hold a bin lock (a compute
        // function, an under-lock listener) that the drainer is waiting for,
        // or be inside a drain itself.
        if (isDraining())
            return 0L;
        long min = Long.MAX_VALUE;
        for (int i = 0; i <= x.shardMask; ++i) {   // one shard at a time, never two
            ExpiryWheel<K,V> w = x.shards.get(i);
            if (w == null)
                continue;
            int prev = w.drainStatus;
            if (prev == DRAIN_PROCESSING ||
                !U.compareAndSetInt(w, DRAINSTATUS, prev, DRAIN_PROCESSING))
                return 0L;
            try {
                long d = shardDelay(w, prev);
                if (d == 0L)
                    return 0L;
                min = Math.min(min, d);
            } finally {
                w.drainStatus = prev;
            }
        }
        return (min == Long.MAX_VALUE) ? Long.MAX_VALUE : unit.convert(min, TimeUnit.NANOSECONDS);
    }

    /** nextExpiryDelay for one shard, owned by the caller: nanoseconds, or Long.MAX_VALUE. */
    private long shardDelay(ExpiryWheel<K,V> w, int prev) {
        if (prev == DRAIN_REQUIRED || w.due != null)
            return 0L;
        transferIntake(w);
        if (w.overdue != null)
            return 0L;
        long now = ticker.read();
        int nowTick = tickAt(now);
        int last = w.lastDrainedTick;
        TimedNode<K,V>[] slots = w.slots;
        int mask = slots.length - 1;
        for (int t = last + 1; t <= nowTick && t - last <= slots.length; ++t)
            if (slots[t & mask] != null)
                return 0L;
        int base = Math.max(last, nowTick);
        for (int k = 1; k <= slots.length; ++k) {
            int t = base + k;
            if (slots[t & mask] != null)
                return Math.max(0L, tickStart(t) - now);
        }
        return Long.MAX_VALUE;
    }

    /** mappingCount() without the gated drain; for tests. */
    final long mappingCountNoDrain() {
        long n = sumCount();
        return (n < 0L) ? 0L : n;
    }

    /** Mode-D events rejected because a dispatcher queue was full (decision D8). */
    final long rejectedEventCount() {
        java.util.concurrent.atomic.LongAdder r = rejectedEvents;
        return (r == null) ? 0L : r.sum();
    }

    /**
     * For tests: {indexed nodes, compaction sweeps started, approximate
     * intake backlog (all stripes)}, summed over the shards, each read
     * while owning it.
     */
    final long[] indexStats() {
        ExpiryIndex<K,V> x;
        long[] r = new long[3];
        if ((x = index) == null)
            return r;
        for (int i = 0; i <= x.shardMask; ++i) {   // one shard at a time, never two
            ExpiryWheel<K,V> w = x.shards.get(i);
            if (w == null)
                continue;
            int prev = acquireDrain(w);
            try {
                long pending = 0L;
                for (IntakeHead h : w.intake)
                    pending += h.pending;
                r[0] += w.indexed;
                r[1] += w.compactions;
                r[2] += pending;
            } finally {
                if (prev >= 0)
                    w.drainStatus = prev;
            }
        }
        return r;
    }

    /** Number of expiry shards in use; for tests. */
    final int expiryShardsInUse() {
        ExpiryIndex<K,V> x;
        return ((x = index) == null) ? 0 : x.shardsInUse();
    }

    /**
     * Returns a snapshot of this map's expiry counters (design §9.6),
     * summed over the shards.
     */
    public ExpiryStats expiryStats() {
        ExpiryIndex<K,V> x;
        if ((x = index) == null)
            return new ExpiryStats(0L, 0L, 0L);
        long runs = 0L, exhausted = 0L;
        for (int i = 0; i <= x.shardMask; ++i) {
            ExpiryWheel<K,V> w = x.shards.get(i);
            if (w != null) {
                runs += w.drainRuns;
                exhausted += w.budgetExhausted;
            }
        }
        return new ExpiryStats(x.expired.sum(), runs, exhausted);
    }

    /*
     * Padded intake stack head: the same inheritance-based padding as
     * CounterCell, so writers on different stripes never share a line.
     */
    abstract static class IntakeHeadPadding {
        long p00, p01, p02, p03, p04, p05, p06, p07,
             p08, p09, p10, p11, p12, p13, p14, p15;
    }

    abstract static class IntakeHeadValue extends IntakeHeadPadding {
        volatile TimedNode<?,?> head;    // Treiber stack through Node.nextExpiry
        int pending;                // approximate: pushes since the last transfer (racy, plain)
    }

    static final class IntakeHead extends IntakeHeadValue {
        long q00, q01, q02, q03, q04, q05, q06, q07,
             q08, q09, q10, q11, q12, q13, q14, q15;
    }

    /**
     * The expiry index of a map: up to EXPIRY_SHARDS independent shards,
     * each a complete wheel (intake, slots, drain status, compaction). A
     * writer files into the shard chosen by its thread probe (as counter
     * cells are chosen), and drains its own shard first, so several threads
     * file and drain in parallel instead of all waiting for one drainer.
     *
     * Correctness does not depend on which shard holds a node: a node is in
     * at most one list (filing claims the node itself, CAS on nextExpiry),
     * expiry re-checks by key under the bin lock, and compaction judges a
     * node by the table alone. Shards are created on first use, so a map
     * written by one thread has one shard. A thread never holds two shards
     * at once, and never waits for a shard while it drains another (see
     * DRAINING): no shard can wait for another in a cycle.
     */
    static final class ExpiryIndex<K,V> {
        final AtomicReferenceArray<ExpiryWheel<K,V>> shards;
        final int shardMask;
        final int slotCount;
        /** Entries removed because they expired, by any shard (expiryStats). */
        final LongAdder expired = new LongAdder();

        ExpiryIndex(int shardCount, int slotCount) {
            int n = 1;
            while (n < shardCount && n < MAX_EXPIRY_SHARDS)    // a power of two, at least 1
                n <<= 1;
            this.shards = new AtomicReferenceArray<>(n);
            this.shardMask = n - 1;
            this.slotCount = slotCount;
        }

        /**
         * Index nodes held by all shards: the drainer's own count for w,
         * the last published count for the others (compaction trigger).
         */
        long indexedTotal(ExpiryWheel<K,V> w) {
            long total = 0L;
            for (int i = 0; i <= shardMask; ++i) {
                ExpiryWheel<K,V> s = shards.get(i);
                if (s != null)
                    total += (s == w) ? w.indexed : s.indexedPublished;
            }
            return total;
        }

        /** Shards created so far. */
        int shardsInUse() {
            int n = 0;
            for (int i = 0; i <= shardMask; ++i)
                if (shards.get(i) != null)
                    ++n;
            return n;
        }
    }

    /*
     * Padding around the shard fields that every timed write reads (its
     * drain gate and the due stack): the same inheritance-based padding as
     * IntakeHead. Without it they shared cache lines with fields the drainer
     * writes for every node it moves (indexed, compactCredit), and with
     * several shards each write read several such lines: 52 % of the time
     * of 16 threads inserting with a TTL went to reading them.
     * (@Contended is ignored outside java.base unless -XX:-RestrictContended.)
     */
    abstract static class WheelGatePadding {
        long p00, p01, p02, p03, p04, p05, p06, p07,
             p08, p09, p10, p11, p12, p13, p14, p15;
    }

    abstract static class WheelGate extends WheelGatePadding {
        volatile int lastDrainedTick;       // every slot up to here is drained
        volatile int drainStatus;           // DRAIN_IDLE / REQUIRED / PROCESSING
        /**
         * Due nodes handed off by the drainer, waiting for expireKey:
         * a Treiber stack of batches that any thread may pop (design
         * §9.3 "shared expiry"). Lets writers share the expensive part
         * of expiry, so its throughput grows with the writers.
         */
        volatile DueBatch due;
    }

    abstract static class WheelGatePadded extends WheelGate {
        long q00, q01, q02, q03, q04, q05, q06, q07,
             q08, q09, q10, q11, q12, q13, q14, q15;
    }

    /**
     * One shard of the expiry index: lock-free intake stacks written by any
     * thread, plus wheel slots owned by whichever thread holds drainStatus
     * == DRAIN_PROCESSING (the CAS/volatile write on drainStatus hands the
     * slots from one drainer to the next).
     */
    static final class ExpiryWheel<K,V> extends WheelGatePadded {
        final ExpiryIndex<K,V> owner;
        final IntakeHead[] intake;
        final int intakeMask;
        final TimedNode<K,V>[] slots;            // drainer only
        TimedNode<K,V> overdue;                  // drainer only: due before lastDrainedTick
        // lastDrainedTick, drainStatus, due: in WheelGate (padded)
        final LongAdder expired;            // the index's (shared by all shards)
        volatile long drainRuns;            // written by the drainer only
        volatile long budgetExhausted;      // written by the drainer only
        int lastDrainExpired;               // drainer only
        DueBatch filling;                   // drainer only: batch being filled
        /* Index compaction (compact()); all drainer only. */
        long indexed;                       // nodes in slots and overdue
        /** indexed as of this shard's last drain, for the other shards. */
        volatile long indexedPublished;
        int compactSlot = -1;               // slot the sweep resumes at; -1: no sweep
        int compactSkip;                    // kept nodes at that slot's head
        long compactions;                   // sweeps started
        long compacted;                     // nodes unlinked by sweeps
        long sweptAt;                       // indexed when this shard's last sweep ended
        long compactCredit;                 // extra visits owed to the sweep: 2 per intake node

        @SuppressWarnings("unchecked")
        ExpiryWheel(int nowTick, ExpiryIndex<K,V> owner) {
            int s = 1;                      // intake stripes, split across the shards
            int perShard = Math.max(1, NCPU / (owner.shardMask + 1));
            while (s < perShard && s < 64)
                s <<= 1;
            IntakeHead[] in = new IntakeHead[s];
            for (int i = 0; i < s; ++i)
                in[i] = new IntakeHead();
            this.owner = owner;
            this.expired = owner.expired;
            this.intake = in;
            this.intakeMask = s - 1;
            this.slots = (TimedNode<K,V>[])new TimedNode<?,?>[owner.slotCount];
            this.lastDrainedTick = nowTick;
        }

        /**
         * Pushes a node claimed by file() onto this thread's stripe.
         * Returns the stripe's approximate backlog.
         */
        int push(TimedNode<K,V> n) {
            int probe;
            if ((probe = getProbe()) == 0) {
                ThreadLocalRandom.current();     // force initialization
                probe = getProbe();
            }
            IntakeHead h = intake[probe & intakeMask];
            for (;;) {
                TimedNode<?,?> top = h.head;
                n.nextExpiry = (top == null) ? expiryEnd() : castNode(top);
                if (U.compareAndSetReference(h, INTAKEHEAD, top, n))
                    return ++h.pending;
                h = intake[(probe = advanceProbe(probe)) & intakeMask];
            }
        }

        @SuppressWarnings("unchecked")
        private static <K,V> TimedNode<K,V> castNode(TimedNode<?,?> n) {
            return (TimedNode<K,V>)n;
        }
    }

    /* ---------------- Counter support -------------- */

    /*
     * Manual padding for CounterCell. The original uses
     * @jdk.internal.vm.annotation.Contended, but HotSpot ignores that
     * annotation for classes outside the boot/platform class loaders unless
     * -XX:-RestrictContended is given, which leaves adjacent cells sharing a
     * cache line (false sharing under concurrent size updates). HotSpot lays
     * out superclass fields before subclass fields, so padding via the class
     * hierarchy reliably isolates 'value' on its own cache lines.
     */
    abstract static class CounterCellPadding {
        // 128 bytes of leading padding.
        long p00, p01, p02, p03, p04, p05, p06, p07,
            p08, p09, p10, p11, p12, p13, p14, p15;
    }

    abstract static class CounterCellValue extends CounterCellPadding {
        volatile long value;
    }

    /**
     * A padded cell for distributing counts.  Adapted from LongAdder
     * and Striped64.  See their internal docs for explanation.
     */
    static final class CounterCell extends CounterCellValue {
        // 128 bytes of trailing padding (same width as @Contended's default).
        long q00, q01, q02, q03, q04, q05, q06, q07,
             q08, q09, q10, q11, q12, q13, q14, q15;
        CounterCell(long x) { value = x; }
    }

    final long sumCount() {
        CounterCell[] cs = counterCells;
        long sum = baseCount;
        if (cs != null) {
            for (CounterCell c : cs)
                if (c != null)
                    sum += c.value;
        }
        return sum;
    }

    // See LongAdder version for explanation
    private final void fullAddCount(long x, boolean wasUncontended) {
        int h;
        if ((h = getProbe()) == 0) {
            ThreadLocalRandom.current();         // force initialization
            h = getProbe();
            wasUncontended = true;
        }
        boolean collide = false;                // True if last slot nonempty
        for (;;) {
            CounterCell[] cs; CounterCell c; int n; long v;
            if ((cs = counterCells) != null && (n = cs.length) > 0) {
                if ((c = cs[(n - 1) & h]) == null) {
                    if (cellsBusy == 0) {            // Try to attach new Cell
                        CounterCell r = new CounterCell(x); // Optimistic create
                        if (cellsBusy == 0 &&
                            U.compareAndSetInt(this, CELLSBUSY, 0, 1)) {
                            boolean created = false;
                            try {               // Recheck under lock
                                CounterCell[] rs; int m, j;
                                if ((rs = counterCells) != null &&
                                    (m = rs.length) > 0 &&
                                    rs[j = (m - 1) & h] == null) {
                                    rs[j] = r;
                                    created = true;
                                }
                            } finally {
                                cellsBusy = 0;
                            }
                            if (created)
                                break;
                            continue;           // Slot is now non-empty
                        }
                    }
                    collide = false;
                }
                else if (!wasUncontended)       // CAS already known to fail
                    wasUncontended = true;      // Continue after rehash
                else if (U.compareAndSetLong(c, CELLVALUE, v = c.value, v + x))
                    break;
                else if (counterCells != cs || n >= NCPU)
                    collide = false;            // At max size or stale
                else if (!collide)
                    collide = true;
                else if (cellsBusy == 0 &&
                         U.compareAndSetInt(this, CELLSBUSY, 0, 1)) {
                    try {
                        if (counterCells == cs) // Expand table unless stale
                            counterCells = Arrays.copyOf(cs, n << 1);
                    } finally {
                        cellsBusy = 0;
                    }
                    collide = false;
                    continue;                   // Retry with expanded table
                }
                h = advanceProbe(h);
            }
            else if (cellsBusy == 0 && counterCells == cs &&
                     U.compareAndSetInt(this, CELLSBUSY, 0, 1)) {
                boolean init = false;
                try {                           // Initialize table
                    if (counterCells == cs) {
                        CounterCell[] rs = new CounterCell[2];
                        rs[h & 1] = new CounterCell(x);
                        counterCells = rs;
                        init = true;
                    }
                } finally {
                    cellsBusy = 0;
                }
                if (init)
                    break;
            }
            else if (U.compareAndSetLong(this, BASECOUNT, v = baseCount, v + x))
                break;                          // Fall back on using base
        }
    }

    /* ---------------- Conversion from/to TreeBins -------------- */

    /**
     * Replaces all linked nodes in bin at given index unless table is
     * too small, in which case resizes instead.
     */
    private final void treeifyBin(Node<K,V>[] tab, int index) {
        Node<K,V> b; int n;
        if (tab != null) {
            if ((n = tab.length) < MIN_TREEIFY_CAPACITY)
                tryPresize(n << 1);
            else if ((b = tabAt(tab, index)) != null && b.hash >= 0) {
                synchronized (b) {
                    if (tabAt(tab, index) == b) {
                        TreeNode<K,V> hd = null, tl = null;
                        for (Node<K,V> e = b; e != null; e = e.next) {
                            TreeNode<K,V> p = carryDeadline(
                                new TreeNode<K,V>(e.hash, e.key, e.val,
                                                  null, null), e);
                            if ((p.prev = tl) == null)
                                hd = p;
                            else
                                tl.next = p;
                            tl = p;
                        }
                        setTabAt(tab, index, new TreeBin<K,V>(hd));
                    }
                }
            }
        }
    }

    /**
     * Returns a list of non-TreeNodes replacing those in given list.
     */
    static <K,V> Node<K,V> untreeify(Node<K,V> b) {
        Node<K,V> hd = null, tl = null;
        for (Node<K,V> q = b; q != null; q = q.next) {
            Node<K,V> p = copyOf(q, null);      // a TimedNode copy if q has a deadline
            if (tl == null)
                hd = p;
            else
                tl.next = p;
            tl = p;
        }
        return hd;
    }

    /* ---------------- TreeNodes -------------- */

    /**
     * Nodes for use in TreeBins.
     */
    static final class TreeNode<K,V> extends TimedNode<K,V> {   // tree bins are rare: always timed-capable
        TreeNode<K,V> parent;  // red-black tree links
        TreeNode<K,V> left;
        TreeNode<K,V> right;
        TreeNode<K,V> prev;    // needed to unlink next upon deletion
        boolean red;

        TreeNode(int hash, K key, V val, Node<K,V> next,
                 TreeNode<K,V> parent) {
            super(hash, key, val, next);
            this.parent = parent;
        }

        Node<K,V> find(int h, Object k) {
            return findTreeNode(h, k, null);
        }

        /**
         * Returns the TreeNode (or null if not found) for the given key
         * starting at given root.
         */
        final TreeNode<K,V> findTreeNode(int h, Object k, Class<?> kc) {
            if (k != null) {
                TreeNode<K,V> p = this;
                do {
                    int ph, dir; K pk; TreeNode<K,V> q;
                    TreeNode<K,V> pl = p.left, pr = p.right;
                    if ((ph = p.hash) > h)
                        p = pl;
                    else if (ph < h)
                        p = pr;
                    else if ((pk = p.key) == k || (pk != null && k.equals(pk)))
                        return p;
                    else if (pl == null)
                        p = pr;
                    else if (pr == null)
                        p = pl;
                    else if ((kc != null ||
                              (kc = comparableClassFor(k)) != null) &&
                             (dir = compareComparables(kc, k, pk)) != 0)
                        p = (dir < 0) ? pl : pr;
                    else if ((q = pr.findTreeNode(h, k, kc)) != null)
                        return q;
                    else
                        p = pl;
                } while (p != null);
            }
            return null;
        }
    }

    /* ---------------- TreeBins -------------- */

    /**
     * TreeNodes used at the heads of bins. TreeBins do not hold user
     * keys or values, but instead point to list of TreeNodes and
     * their root. They also maintain a parasitic read-write lock
     * forcing writers (who hold bin lock) to wait for readers (who do
     * not) to complete before tree restructuring operations.
     */
    static final class TreeBin<K,V> extends Node<K,V> {
        TreeNode<K,V> root;
        volatile TreeNode<K,V> first;
        volatile Thread waiter;
        volatile int lockState;
        // values for lockState
        static final int WRITER = 1; // set while holding write lock
        static final int WAITER = 2; // set when waiting for write lock
        static final int READER = 4; // increment value for setting read lock

        /**
         * Tie-breaking utility for ordering insertions when equal
         * hashCodes and non-comparable. We don't require a total
         * order, just a consistent insertion rule to maintain
         * equivalence across rebalancings. Tie-breaking further than
         * necessary simplifies testing a bit.
         */
        static int tieBreakOrder(Object a, Object b) {
            int d;
            if (a == null || b == null ||
                (d = a.getClass().getName().
                 compareTo(b.getClass().getName())) == 0)
                d = (System.identityHashCode(a) <= System.identityHashCode(b) ?
                     -1 : 1);
            return d;
        }

        /**
         * Creates bin with initial set of nodes headed by b.
         */
        TreeBin(TreeNode<K,V> b) {
            super(TREEBIN, null, null);
            this.first = b;
            TreeNode<K,V> r = null;
            for (TreeNode<K,V> x = b, next; x != null; x = next) {
                next = (TreeNode<K,V>)x.next;
                x.left = x.right = null;
                if (r == null) {
                    x.parent = null;
                    x.red = false;
                    r = x;
                }
                else {
                    K k = x.key;
                    int h = x.hash;
                    Class<?> kc = null;
                    for (TreeNode<K,V> p = r;;) {
                        int dir, ph;
                        K pk = p.key;
                        if ((ph = p.hash) > h)
                            dir = -1;
                        else if (ph < h)
                            dir = 1;
                        else if ((kc == null &&
                                  (kc = comparableClassFor(k)) == null) ||
                                 (dir = compareComparables(kc, k, pk)) == 0)
                            dir = tieBreakOrder(k, pk);
                        TreeNode<K,V> xp = p;
                        if ((p = (dir <= 0) ? p.left : p.right) == null) {
                            x.parent = xp;
                            if (dir <= 0)
                                xp.left = x;
                            else
                                xp.right = x;
                            r = balanceInsertion(r, x);
                            break;
                        }
                    }
                }
            }
            this.root = r;
            assert checkInvariants(root);
        }

        /**
         * Acquires write lock for tree restructuring.
         */
        private final void lockRoot() {
            if (!U.compareAndSetInt(this, LOCKSTATE, 0, WRITER))
                contendedLock(); // offload to separate method
        }

        /**
         * Releases write lock for tree restructuring.
         */
        private final void unlockRoot() {
            lockState = 0;
        }

        /**
         * Possibly blocks awaiting root lock.
         */
        private final void contendedLock() {
            Thread current = Thread.currentThread(), w;
            for (int s;;) {
                if (((s = lockState) & ~WAITER) == 0) {
                    if (U.compareAndSetInt(this, LOCKSTATE, s, WRITER)) {
                        if (waiter == current)
                            U.compareAndSetReference(this, WAITERTHREAD, current, null);
                        return;
                    }
                }
                else if ((s & WAITER) == 0)
                    U.compareAndSetInt(this, LOCKSTATE, s, s | WAITER);
                else if ((w = waiter) == null)
                    U.compareAndSetReference(this, WAITERTHREAD, null, current);
                else if (w == current)
                    LockSupport.park(this);
            }
        }

        /**
         * Returns matching node or null if none. Tries to search
         * using tree comparisons from root, but continues linear
         * search when lock not available.
         */
        final Node<K,V> find(int h, Object k) {
            if (k != null) {
                for (Node<K,V> e = first; e != null; ) {
                    int s; K ek;
                    if (((s = lockState) & (WAITER|WRITER)) != 0) {
                        if (e.hash == h &&
                            ((ek = e.key) == k || (ek != null && k.equals(ek))))
                            return e;
                        e = e.next;
                    }
                    else if (U.compareAndSetInt(this, LOCKSTATE, s,
                                                 s + READER)) {
                        TreeNode<K,V> r, p;
                        try {
                            p = ((r = root) == null ? null :
                                 r.findTreeNode(h, k, null));
                        } finally {
                            Thread w;
                            if (U.getAndAddInt(this, LOCKSTATE, -READER) ==
                                (READER|WAITER) && (w = waiter) != null)
                                LockSupport.unpark(w);
                        }
                        return p;
                    }
                }
            }
            return null;
        }

        /**
         * Finds or adds a node.
         * @return null if added
         */
        final TreeNode<K,V> putTreeVal(int h, K k, V v) {
            return putTreeVal(h, k, v, 0);
        }

        /**
         * Finds or adds a node; a new node gets the given deadline and
         * becomes {@code first}.
         * @return null if added
         */
        final TreeNode<K,V> putTreeVal(int h, K k, V v, int deadline) {
            Class<?> kc = null;
            boolean searched = false;
            for (TreeNode<K,V> p = root;;) {
                int dir, ph; K pk;
                if (p == null) {
                    TreeNode<K,V> x = new TreeNode<K,V>(h, k, v, null, null);
                    if (deadline != 0)
                        x.deadline = deadline;
                    first = root = x;
                    break;
                }
                else if ((ph = p.hash) > h)
                    dir = -1;
                else if (ph < h)
                    dir = 1;
                else if ((pk = p.key) == k || (pk != null && k.equals(pk)))
                    return p;
                else if ((kc == null &&
                          (kc = comparableClassFor(k)) == null) ||
                         (dir = compareComparables(kc, k, pk)) == 0) {
                    if (!searched) {
                        TreeNode<K,V> q, ch;
                        searched = true;
                        if (((ch = p.left) != null &&
                             (q = ch.findTreeNode(h, k, kc)) != null) ||
                            ((ch = p.right) != null &&
                             (q = ch.findTreeNode(h, k, kc)) != null))
                            return q;
                    }
                    dir = tieBreakOrder(k, pk);
                }

                TreeNode<K,V> xp = p;
                if ((p = (dir <= 0) ? p.left : p.right) == null) {
                    TreeNode<K,V> x, f = first;
                    x = new TreeNode<K,V>(h, k, v, f, xp);
                    if (deadline != 0)
                        x.deadline = deadline;
                    first = x;
                    if (f != null)
                        f.prev = x;
                    if (dir <= 0)
                        xp.left = x;
                    else
                        xp.right = x;
                    if (!xp.red)
                        x.red = true;
                    else {
                        lockRoot();
                        try {
                            root = balanceInsertion(root, x);
                        } finally {
                            unlockRoot();
                        }
                    }
                    break;
                }
            }
            assert checkInvariants(root);
            return null;
        }

        /**
         * Removes the given node, that must be present before this
         * call.  This is messier than typical red-black deletion code
         * because we cannot swap the contents of an interior node
         * with a leaf successor that is pinned by "next" pointers
         * that are accessible independently of lock. So instead we
         * swap the tree linkages.
         *
         * @return true if now too small, so should be untreeified
         */
        final boolean removeTreeNode(TreeNode<K,V> p) {
            TreeNode<K,V> next = (TreeNode<K,V>)p.next;
            TreeNode<K,V> pred = p.prev;  // unlink traversal pointers
            TreeNode<K,V> r, rl;
            if (pred == null)
                first = next;
            else
                pred.next = next;
            if (next != null)
                next.prev = pred;
            if (first == null) {
                root = null;
                return true;
            }
            if ((r = root) == null || r.right == null || // too small
                (rl = r.left) == null || rl.left == null)
                return true;
            lockRoot();
            try {
                TreeNode<K,V> replacement;
                TreeNode<K,V> pl = p.left;
                TreeNode<K,V> pr = p.right;
                if (pl != null && pr != null) {
                    TreeNode<K,V> s = pr, sl;
                    while ((sl = s.left) != null) // find successor
                        s = sl;
                    boolean c = s.red; s.red = p.red; p.red = c; // swap colors
                    TreeNode<K,V> sr = s.right;
                    TreeNode<K,V> pp = p.parent;
                    if (s == pr) { // p was s's direct parent
                        p.parent = s;
                        s.right = p;
                    }
                    else {
                        TreeNode<K,V> sp = s.parent;
                        if ((p.parent = sp) != null) {
                            if (s == sp.left)
                                sp.left = p;
                            else
                                sp.right = p;
                        }
                        if ((s.right = pr) != null)
                            pr.parent = s;
                    }
                    p.left = null;
                    if ((p.right = sr) != null)
                        sr.parent = p;
                    if ((s.left = pl) != null)
                        pl.parent = s;
                    if ((s.parent = pp) == null)
                        r = s;
                    else if (p == pp.left)
                        pp.left = s;
                    else
                        pp.right = s;
                    if (sr != null)
                        replacement = sr;
                    else
                        replacement = p;
                }
                else if (pl != null)
                    replacement = pl;
                else if (pr != null)
                    replacement = pr;
                else
                    replacement = p;
                if (replacement != p) {
                    TreeNode<K,V> pp = replacement.parent = p.parent;
                    if (pp == null)
                        r = replacement;
                    else if (p == pp.left)
                        pp.left = replacement;
                    else
                        pp.right = replacement;
                    p.left = p.right = p.parent = null;
                }

                root = (p.red) ? r : balanceDeletion(r, replacement);

                if (p == replacement) {  // detach pointers
                    TreeNode<K,V> pp;
                    if ((pp = p.parent) != null) {
                        if (p == pp.left)
                            pp.left = null;
                        else if (p == pp.right)
                            pp.right = null;
                        p.parent = null;
                    }
                }
            } finally {
                unlockRoot();
            }
            assert checkInvariants(root);
            return false;
        }

        /* ------------------------------------------------------------ */
        // Red-black tree methods, all adapted from CLR

        static <K,V> TreeNode<K,V> rotateLeft(TreeNode<K,V> root,
                                              TreeNode<K,V> p) {
            TreeNode<K,V> r, pp, rl;
            if (p != null && (r = p.right) != null) {
                if ((rl = p.right = r.left) != null)
                    rl.parent = p;
                if ((pp = r.parent = p.parent) == null)
                    (root = r).red = false;
                else if (pp.left == p)
                    pp.left = r;
                else
                    pp.right = r;
                r.left = p;
                p.parent = r;
            }
            return root;
        }

        static <K,V> TreeNode<K,V> rotateRight(TreeNode<K,V> root,
                                               TreeNode<K,V> p) {
            TreeNode<K,V> l, pp, lr;
            if (p != null && (l = p.left) != null) {
                if ((lr = p.left = l.right) != null)
                    lr.parent = p;
                if ((pp = l.parent = p.parent) == null)
                    (root = l).red = false;
                else if (pp.right == p)
                    pp.right = l;
                else
                    pp.left = l;
                l.right = p;
                p.parent = l;
            }
            return root;
        }

        static <K,V> TreeNode<K,V> balanceInsertion(TreeNode<K,V> root,
                                                    TreeNode<K,V> x) {
            x.red = true;
            for (TreeNode<K,V> xp, xpp, xppl, xppr;;) {
                if ((xp = x.parent) == null) {
                    x.red = false;
                    return x;
                }
                else if (!xp.red || (xpp = xp.parent) == null)
                    return root;
                if (xp == (xppl = xpp.left)) {
                    if ((xppr = xpp.right) != null && xppr.red) {
                        xppr.red = false;
                        xp.red = false;
                        xpp.red = true;
                        x = xpp;
                    }
                    else {
                        if (x == xp.right) {
                            root = rotateLeft(root, x = xp);
                            xpp = (xp = x.parent) == null ? null : xp.parent;
                        }
                        if (xp != null) {
                            xp.red = false;
                            if (xpp != null) {
                                xpp.red = true;
                                root = rotateRight(root, xpp);
                            }
                        }
                    }
                }
                else {
                    if (xppl != null && xppl.red) {
                        xppl.red = false;
                        xp.red = false;
                        xpp.red = true;
                        x = xpp;
                    }
                    else {
                        if (x == xp.left) {
                            root = rotateRight(root, x = xp);
                            xpp = (xp = x.parent) == null ? null : xp.parent;
                        }
                        if (xp != null) {
                            xp.red = false;
                            if (xpp != null) {
                                xpp.red = true;
                                root = rotateLeft(root, xpp);
                            }
                        }
                    }
                }
            }
        }

        static <K,V> TreeNode<K,V> balanceDeletion(TreeNode<K,V> root,
                                                   TreeNode<K,V> x) {
            for (TreeNode<K,V> xp, xpl, xpr;;) {
                if (x == null || x == root)
                    return root;
                else if ((xp = x.parent) == null) {
                    x.red = false;
                    return x;
                }
                else if (x.red) {
                    x.red = false;
                    return root;
                }
                else if ((xpl = xp.left) == x) {
                    if ((xpr = xp.right) != null && xpr.red) {
                        xpr.red = false;
                        xp.red = true;
                        root = rotateLeft(root, xp);
                        xpr = (xp = x.parent) == null ? null : xp.right;
                    }
                    if (xpr == null)
                        x = xp;
                    else {
                        TreeNode<K,V> sl = xpr.left, sr = xpr.right;
                        if ((sr == null || !sr.red) &&
                            (sl == null || !sl.red)) {
                            xpr.red = true;
                            x = xp;
                        }
                        else {
                            if (sr == null || !sr.red) {
                                if (sl != null)
                                    sl.red = false;
                                xpr.red = true;
                                root = rotateRight(root, xpr);
                                xpr = (xp = x.parent) == null ?
                                    null : xp.right;
                            }
                            if (xpr != null) {
                                xpr.red = (xp == null) ? false : xp.red;
                                if ((sr = xpr.right) != null)
                                    sr.red = false;
                            }
                            if (xp != null) {
                                xp.red = false;
                                root = rotateLeft(root, xp);
                            }
                            x = root;
                        }
                    }
                }
                else { // symmetric
                    if (xpl != null && xpl.red) {
                        xpl.red = false;
                        xp.red = true;
                        root = rotateRight(root, xp);
                        xpl = (xp = x.parent) == null ? null : xp.left;
                    }
                    if (xpl == null)
                        x = xp;
                    else {
                        TreeNode<K,V> sl = xpl.left, sr = xpl.right;
                        if ((sl == null || !sl.red) &&
                            (sr == null || !sr.red)) {
                            xpl.red = true;
                            x = xp;
                        }
                        else {
                            if (sl == null || !sl.red) {
                                if (sr != null)
                                    sr.red = false;
                                xpl.red = true;
                                root = rotateLeft(root, xpl);
                                xpl = (xp = x.parent) == null ?
                                    null : xp.left;
                            }
                            if (xpl != null) {
                                xpl.red = (xp == null) ? false : xp.red;
                                if ((sl = xpl.left) != null)
                                    sl.red = false;
                            }
                            if (xp != null) {
                                xp.red = false;
                                root = rotateRight(root, xp);
                            }
                            x = root;
                        }
                    }
                }
            }
        }

        /**
         * Checks invariants recursively for the tree of Nodes rooted at t.
         */
        static <K,V> boolean checkInvariants(TreeNode<K,V> t) {
            TreeNode<K,V> tp = t.parent, tl = t.left, tr = t.right,
                tb = t.prev, tn = (TreeNode<K,V>)t.next;
            if (tb != null && tb.next != t)
                return false;
            if (tn != null && tn.prev != t)
                return false;
            if (tp != null && t != tp.left && t != tp.right)
                return false;
            if (tl != null && (tl.parent != t || tl.hash > t.hash))
                return false;
            if (tr != null && (tr.parent != t || tr.hash < t.hash))
                return false;
            if (t.red && tl != null && tl.red && tr != null && tr.red)
                return false;
            if (tl != null && !checkInvariants(tl))
                return false;
            if (tr != null && !checkInvariants(tr))
                return false;
            return true;
        }

        private static final long LOCKSTATE
            = U.objectFieldOffset(TreeBin.class, "lockState");
        private static final long WAITERTHREAD
            = U.objectFieldOffset(TreeBin.class, "waiter");
    }

    /* ----------------Table Traversal -------------- */

    /**
     * Records the table, its length, and current traversal index for a
     * traverser that must process a region of a forwarded table before
     * proceeding with current table.
     */
    static final class TableStack<K,V> {
        int length;
        int index;
        Node<K,V>[] tab;
        TableStack<K,V> next;
    }

    /**
     * Encapsulates traversal for methods such as containsValue; also
     * serves as a base class for other iterators and spliterators.
     *
     * Method advance visits once each still-valid node that was
     * reachable upon iterator construction. It might miss some that
     * were added to a bin after the bin was visited, which is OK wrt
     * consistency guarantees. Maintaining this property in the face
     * of possible ongoing resizes requires a fair amount of
     * bookkeeping state that is difficult to optimize away amidst
     * volatile accesses.  Even so, traversal maintains reasonable
     * throughput.
     *
     * Normally, iteration proceeds bin-by-bin traversing lists.
     * However, if the table has been resized, then all future steps
     * must traverse both the bin at the current index as well as at
     * (index + baseSize); and so on for further resizings. To
     * paranoically cope with potential sharing by users of iterators
     * across threads, iteration terminates if a bounds checks fails
     * for a table read.
     */
    static class Traverser<K,V> {
        Node<K,V>[] tab;        // current table; updated if resized
        Node<K,V> next;         // the next entry to use
        TableStack<K,V> stack, spare; // to save/restore on ForwardingNodes
        int index;              // index of bin to use next
        int baseIndex;          // current index of initial table
        int baseLimit;          // index bound for initial table
        final int baseSize;     // initial table size
        int expiryTick;         // tick snapshot; nodes expired at it are skipped (0 = none)

        Traverser(Node<K,V>[] tab, int size, int index, int limit) {
            this.tab = tab;
            this.baseSize = size;
            this.baseIndex = this.index = index;
            this.baseLimit = limit;
            this.next = null;
        }

        /** Gives a split-off child the same expiry snapshot. */
        final <T extends Traverser<K,V>> T inheritTick(T child) {
            child.expiryTick = expiryTick;
            return child;
        }

        /**
         * Advances if possible, returning next valid node, or null if none.
         * A map without TTL entries (expiry tick snapshot 0) takes the
         * unmodified JDK loop (design §6.2).
         */
        final Node<K,V> advance() {
            return (expiryTick == 0) ? advanceAll() : advanceLive();
        }

        /** The JDK loop: no node can be expired. */
        private Node<K,V> advanceAll() {
            Node<K,V> e;
            if ((e = next) != null)
                e = e.next;
            for (;;) {
                Node<K,V>[] t; int i, n;  // must use locals in checks
                if (e != null)
                    return next = e;
                if (baseIndex >= baseLimit || (t = tab) == null ||
                    (n = t.length) <= (i = index) || i < 0)
                    return next = null;
                if ((e = tabAt(t, i)) != null && e.hash < 0) {
                    if (e instanceof ForwardingNode) {
                        tab = ((ForwardingNode<K,V>)e).nextTable;
                        e = null;
                        pushState(t, i, n);
                        continue;
                    }
                    else if (e instanceof TreeBin)
                        e = ((TreeBin<K,V>)e).first;
                    else
                        e = null;
                }
                if (stack != null)
                    recoverState(n);
                else if ((index = i + baseSize) >= n)
                    index = ++baseIndex; // visit upper slots if present
            }
        }

        /** As advanceAll, skipping expired entries (reads only hide, design §6.2). */
        private Node<K,V> advanceLive() {
            Node<K,V> e;
            if ((e = next) != null)
                e = e.next;
            for (;;) {
                Node<K,V>[] t; int i, n;  // must use locals in checks
                if (e != null) {
                    if (!expiredAt(deadlineOf(e), expiryTick))
                        return next = e;
                    e = e.next;         // skip an expired entry (reads only hide, design §6.2)
                    continue;
                }
                if (baseIndex >= baseLimit || (t = tab) == null ||
                    (n = t.length) <= (i = index) || i < 0)
                    return next = null;
                if ((e = tabAt(t, i)) != null && e.hash < 0) {
                    if (e instanceof ForwardingNode) {
                        tab = ((ForwardingNode<K,V>)e).nextTable;
                        e = null;
                        pushState(t, i, n);
                        continue;
                    }
                    else if (e instanceof TreeBin)
                        e = ((TreeBin<K,V>)e).first;
                    else
                        e = null;
                }
                if (stack != null)
                    recoverState(n);
                else if ((index = i + baseSize) >= n)
                    index = ++baseIndex; // visit upper slots if present
            }
        }

        /**
         * Saves traversal state upon encountering a forwarding node.
         */
        private void pushState(Node<K,V>[] t, int i, int n) {
            TableStack<K,V> s = spare;  // reuse if possible
            if (s != null)
                spare = s.next;
            else
                s = new TableStack<K,V>();
            s.tab = t;
            s.length = n;
            s.index = i;
            s.next = stack;
            stack = s;
        }

        /**
         * Possibly pops traversal state.
         *
         * @param n length of current table
         */
        private void recoverState(int n) {
            TableStack<K,V> s; int len;
            while ((s = stack) != null && (index += (len = s.length)) >= n) {
                n = len;
                index = s.index;
                tab = s.tab;
                s.tab = null;
                TableStack<K,V> next = s.next;
                s.next = spare; // save for reuse
                stack = next;
                spare = s;
            }
            if (s == null && (index += baseSize) >= n)
                index = ++baseIndex;
        }
    }

    /**
     * Base of key, value, and entry Iterators. Adds fields to
     * Traverser to support iterator.remove.
     */
    static class BaseIterator<K,V> extends Traverser<K,V> {
        final ObservableConcurrentHashMap<K,V> map;
        Node<K,V> lastReturned;
        BaseIterator(Node<K,V>[] tab, int size, int index, int limit,
                    ObservableConcurrentHashMap<K,V> map) {
            super(tab, size, index, limit);
            this.map = map;
            this.expiryTick = map.readTick();
            advance();
        }

        public final boolean hasNext() { return next != null; }
        public final boolean hasMoreElements() { return next != null; }

        public final void remove() {
            Node<K,V> p;
            if ((p = lastReturned) == null)
                throw new IllegalStateException();
            lastReturned = null;
            map.replaceNode(p.key, null, null);
        }
    }

    static final class KeyIterator<K,V> extends BaseIterator<K,V>
        implements Iterator<K>, Enumeration<K> {
        KeyIterator(Node<K,V>[] tab, int size, int index, int limit,
                    ObservableConcurrentHashMap<K,V> map) {
            super(tab, size, index, limit, map);
        }

        public final K next() {
            Node<K,V> p;
            if ((p = next) == null)
                throw new NoSuchElementException();
            K k = p.key;
            lastReturned = p;
            advance();
            return k;
        }

        public final K nextElement() { return next(); }
    }

    static final class ValueIterator<K,V> extends BaseIterator<K,V>
        implements Iterator<V>, Enumeration<V> {
        ValueIterator(Node<K,V>[] tab, int size, int index, int limit,
                      ObservableConcurrentHashMap<K,V> map) {
            super(tab, size, index, limit, map);
        }

        public final V next() {
            Node<K,V> p;
            if ((p = next) == null)
                throw new NoSuchElementException();
            V v = p.val;
            lastReturned = p;
            advance();
            return v;
        }

        public final V nextElement() { return next(); }
    }

    static final class EntryIterator<K,V> extends BaseIterator<K,V>
        implements Iterator<Entry<K,V>> {
        EntryIterator(Node<K,V>[] tab, int size, int index, int limit,
                      ObservableConcurrentHashMap<K,V> map) {
            super(tab, size, index, limit, map);
        }

        public final Entry<K,V> next() {
            Node<K,V> p;
            if ((p = next) == null)
                throw new NoSuchElementException();
            K k = p.key;
            V v = p.val;
            lastReturned = p;
            advance();
            return new MapEntry<K,V>(k, v, map);
        }
    }

    /**
     * Exported Entry for EntryIterator.
     */
    static final class MapEntry<K,V> implements Entry<K,V> {
        final K key; // non-null
        V val;       // non-null
        final ObservableConcurrentHashMap<K,V> map;
        MapEntry(K key, V val, ObservableConcurrentHashMap<K,V> map) {
            this.key = key;
            this.val = val;
            this.map = map;
        }
        public K getKey()        { return key; }
        public V getValue()      { return val; }
        public int hashCode()    { return key.hashCode() ^ val.hashCode(); }
        public String toString() {
            return mapEntryToString(key, val);
        }

        public boolean equals(Object o) {
            Object k, v; Entry<?,?> e;
            return ((o instanceof Map.Entry) &&
                    (k = (e = (Entry<?,?>)o).getKey()) != null &&
                    (v = e.getValue()) != null &&
                    (k == key || k.equals(key)) &&
                    (v == val || v.equals(val)));
        }

        /**
         * Sets our entry's value and writes through to the map. The
         * value to return is somewhat arbitrary here. Since we do not
         * necessarily track asynchronous changes, the most recent
         * "previous" value could be different from what we return (or
         * could even have been removed, in which case the put will
         * re-establish). We do not and cannot guarantee more.
         */
        public V setValue(V value) {
            if (value == null) throw new NullPointerException();
            V v = val;
            val = value;
            map.put(key, value);
            return v;
        }
    }

    static final class KeySpliterator<K,V> extends Traverser<K,V>
        implements Spliterator<K> {
        long est;               // size estimate
        KeySpliterator(Node<K,V>[] tab, int size, int index, int limit,
                       long est) {
            super(tab, size, index, limit);
            this.est = est;
        }

        public KeySpliterator<K,V> trySplit() {
            int i, f, h;
            return (h = ((i = baseIndex) + (f = baseLimit)) >>> 1) <= i ? null :
                inheritTick(new KeySpliterator<K,V>(tab, baseSize, baseLimit = h,
                                        f, est >>>= 1));
        }

        public void forEachRemaining(Consumer<? super K> action) {
            if (action == null) throw new NullPointerException();
            for (Node<K,V> p; (p = advance()) != null;)
                action.accept(p.key);
        }

        public boolean tryAdvance(Consumer<? super K> action) {
            if (action == null) throw new NullPointerException();
            Node<K,V> p;
            if ((p = advance()) == null)
                return false;
            action.accept(p.key);
            return true;
        }

        public long estimateSize() { return est; }

        public int characteristics() {
            return Spliterator.DISTINCT | Spliterator.CONCURRENT |
                Spliterator.NONNULL;
        }
    }

    static final class ValueSpliterator<K,V> extends Traverser<K,V>
        implements Spliterator<V> {
        long est;               // size estimate
        ValueSpliterator(Node<K,V>[] tab, int size, int index, int limit,
                         long est) {
            super(tab, size, index, limit);
            this.est = est;
        }

        public ValueSpliterator<K,V> trySplit() {
            int i, f, h;
            return (h = ((i = baseIndex) + (f = baseLimit)) >>> 1) <= i ? null :
                inheritTick(new ValueSpliterator<K,V>(tab, baseSize, baseLimit = h,
                                          f, est >>>= 1));
        }

        public void forEachRemaining(Consumer<? super V> action) {
            if (action == null) throw new NullPointerException();
            for (Node<K,V> p; (p = advance()) != null;)
                action.accept(p.val);
        }

        public boolean tryAdvance(Consumer<? super V> action) {
            if (action == null) throw new NullPointerException();
            Node<K,V> p;
            if ((p = advance()) == null)
                return false;
            action.accept(p.val);
            return true;
        }

        public long estimateSize() { return est; }

        public int characteristics() {
            return Spliterator.CONCURRENT | Spliterator.NONNULL;
        }
    }

    static final class EntrySpliterator<K,V> extends Traverser<K,V>
        implements Spliterator<Entry<K,V>> {
        final ObservableConcurrentHashMap<K,V> map; // To export MapEntry
        long est;               // size estimate
        EntrySpliterator(Node<K,V>[] tab, int size, int index, int limit,
                         long est, ObservableConcurrentHashMap<K,V> map) {
            super(tab, size, index, limit);
            this.map = map;
            this.est = est;
        }

        public EntrySpliterator<K,V> trySplit() {
            int i, f, h;
            return (h = ((i = baseIndex) + (f = baseLimit)) >>> 1) <= i ? null :
                inheritTick(new EntrySpliterator<K,V>(tab, baseSize, baseLimit = h,
                                          f, est >>>= 1, map));
        }

        public void forEachRemaining(Consumer<? super Entry<K,V>> action) {
            if (action == null) throw new NullPointerException();
            for (Node<K,V> p; (p = advance()) != null; )
                action.accept(new MapEntry<K,V>(p.key, p.val, map));
        }

        public boolean tryAdvance(Consumer<? super Entry<K,V>> action) {
            if (action == null) throw new NullPointerException();
            Node<K,V> p;
            if ((p = advance()) == null)
                return false;
            action.accept(new MapEntry<K,V>(p.key, p.val, map));
            return true;
        }

        public long estimateSize() { return est; }

        public int characteristics() {
            return Spliterator.DISTINCT | Spliterator.CONCURRENT |
                Spliterator.NONNULL;
        }
    }

    // Parallel bulk operations

    /**
     * Computes initial batch value for bulk tasks. The returned value
     * is approximately exp2 of the number of times (minus one) to
     * split task by two before executing leaf action. This value is
     * faster to compute and more convenient to use as a guide to
     * splitting than is the depth, since it is used while dividing by
     * two anyway.
     */
    final int batchFor(long b) {
        long n;
        if (b == Long.MAX_VALUE || (n = sumCount()) <= 1L || n < b)
            return 0;
        int sp = ForkJoinPool.getCommonPoolParallelism() << 2; // slack of 4
        return (b <= 0L || (n /= b) >= sp) ? sp : (int)n;
    }

    /**
     * Performs the given action for each (key, value).
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param action the action
     * @since 1.8
     */
    public void forEach(long parallelismThreshold,
                        BiConsumer<? super K,? super V> action) {
        if (action == null) throw new NullPointerException();
        new ForEachMappingTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             action).invoke();
    }

    /**
     * Performs the given action for each non-null transformation
     * of each (key, value).
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element, or null if there is no transformation (in
     * which case the action is not applied)
     * @param action the action
     * @param <U> the return type of the transformer
     * @since 1.8
     */
    public <U> void forEach(long parallelismThreshold,
                            BiFunction<? super K, ? super V, ? extends U> transformer,
                            Consumer<? super U> action) {
        if (transformer == null || action == null)
            throw new NullPointerException();
        new ForEachTransformedMappingTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             transformer, action).invoke();
    }

    /**
     * Returns a non-null result from applying the given search
     * function on each (key, value), or null if none.  Upon
     * success, further element processing is suppressed and the
     * results of any other parallel invocations of the search
     * function are ignored.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param searchFunction a function returning a non-null
     * result on success, else null
     * @param <U> the return type of the search function
     * @return a non-null result from applying the given search
     * function on each (key, value), or null if none
     * @since 1.8
     */
    public <U> U search(long parallelismThreshold,
                        BiFunction<? super K, ? super V, ? extends U> searchFunction) {
        if (searchFunction == null) throw new NullPointerException();
        return new SearchMappingsTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             searchFunction, new AtomicReference<U>()).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all (key, value) pairs using the given reducer to
     * combine values, or null if none.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element, or null if there is no transformation (in
     * which case it is not combined)
     * @param reducer a commutative associative combining function
     * @param <U> the return type of the transformer
     * @return the result of accumulating the given transformation
     * of all (key, value) pairs
     * @since 1.8
     */
    public <U> U reduce(long parallelismThreshold,
                        BiFunction<? super K, ? super V, ? extends U> transformer,
                        BiFunction<? super U, ? super U, ? extends U> reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceMappingsTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all (key, value) pairs using the given reducer to
     * combine values, and the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all (key, value) pairs
     * @since 1.8
     */
    public double reduceToDouble(long parallelismThreshold,
                                 ToDoubleBiFunction<? super K, ? super V> transformer,
                                 double basis,
                                 DoubleBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceMappingsToDoubleTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all (key, value) pairs using the given reducer to
     * combine values, and the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all (key, value) pairs
     * @since 1.8
     */
    public long reduceToLong(long parallelismThreshold,
                             ToLongBiFunction<? super K, ? super V> transformer,
                             long basis,
                             LongBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceMappingsToLongTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all (key, value) pairs using the given reducer to
     * combine values, and the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all (key, value) pairs
     * @since 1.8
     */
    public int reduceToInt(long parallelismThreshold,
                           ToIntBiFunction<? super K, ? super V> transformer,
                           int basis,
                           IntBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceMappingsToIntTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Performs the given action for each key.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param action the action
     * @since 1.8
     */
    public void forEachKey(long parallelismThreshold,
                           Consumer<? super K> action) {
        if (action == null) throw new NullPointerException();
        new ForEachKeyTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             action).invoke();
    }

    /**
     * Performs the given action for each non-null transformation
     * of each key.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element, or null if there is no transformation (in
     * which case the action is not applied)
     * @param action the action
     * @param <U> the return type of the transformer
     * @since 1.8
     */
    public <U> void forEachKey(long parallelismThreshold,
                               Function<? super K, ? extends U> transformer,
                               Consumer<? super U> action) {
        if (transformer == null || action == null)
            throw new NullPointerException();
        new ForEachTransformedKeyTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             transformer, action).invoke();
    }

    /**
     * Returns a non-null result from applying the given search
     * function on each key, or null if none. Upon success,
     * further element processing is suppressed and the results of
     * any other parallel invocations of the search function are
     * ignored.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param searchFunction a function returning a non-null
     * result on success, else null
     * @param <U> the return type of the search function
     * @return a non-null result from applying the given search
     * function on each key, or null if none
     * @since 1.8
     */
    public <U> U searchKeys(long parallelismThreshold,
                            Function<? super K, ? extends U> searchFunction) {
        if (searchFunction == null) throw new NullPointerException();
        return new SearchKeysTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             searchFunction, new AtomicReference<U>()).invoke();
    }

    /**
     * Returns the result of accumulating all keys using the given
     * reducer to combine values, or null if none.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param reducer a commutative associative combining function
     * @return the result of accumulating all keys using the given
     * reducer to combine values, or null if none
     * @since 1.8
     */
    public K reduceKeys(long parallelismThreshold,
                        BiFunction<? super K, ? super K, ? extends K> reducer) {
        if (reducer == null) throw new NullPointerException();
        return new ReduceKeysTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all keys using the given reducer to combine values, or
     * null if none.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element, or null if there is no transformation (in
     * which case it is not combined)
     * @param reducer a commutative associative combining function
     * @param <U> the return type of the transformer
     * @return the result of accumulating the given transformation
     * of all keys
     * @since 1.8
     */
    public <U> U reduceKeys(long parallelismThreshold,
                            Function<? super K, ? extends U> transformer,
         BiFunction<? super U, ? super U, ? extends U> reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceKeysTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all keys using the given reducer to combine values, and
     * the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all keys
     * @since 1.8
     */
    public double reduceKeysToDouble(long parallelismThreshold,
                                     ToDoubleFunction<? super K> transformer,
                                     double basis,
                                     DoubleBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceKeysToDoubleTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all keys using the given reducer to combine values, and
     * the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all keys
     * @since 1.8
     */
    public long reduceKeysToLong(long parallelismThreshold,
                                 ToLongFunction<? super K> transformer,
                                 long basis,
                                 LongBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceKeysToLongTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all keys using the given reducer to combine values, and
     * the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all keys
     * @since 1.8
     */
    public int reduceKeysToInt(long parallelismThreshold,
                               ToIntFunction<? super K> transformer,
                               int basis,
                               IntBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceKeysToIntTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Performs the given action for each value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param action the action
     * @since 1.8
     */
    public void forEachValue(long parallelismThreshold,
                             Consumer<? super V> action) {
        if (action == null)
            throw new NullPointerException();
        new ForEachValueTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             action).invoke();
    }

    /**
     * Performs the given action for each non-null transformation
     * of each value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element, or null if there is no transformation (in
     * which case the action is not applied)
     * @param action the action
     * @param <U> the return type of the transformer
     * @since 1.8
     */
    public <U> void forEachValue(long parallelismThreshold,
                                 Function<? super V, ? extends U> transformer,
                                 Consumer<? super U> action) {
        if (transformer == null || action == null)
            throw new NullPointerException();
        new ForEachTransformedValueTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             transformer, action).invoke();
    }

    /**
     * Returns a non-null result from applying the given search
     * function on each value, or null if none.  Upon success,
     * further element processing is suppressed and the results of
     * any other parallel invocations of the search function are
     * ignored.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param searchFunction a function returning a non-null
     * result on success, else null
     * @param <U> the return type of the search function
     * @return a non-null result from applying the given search
     * function on each value, or null if none
     * @since 1.8
     */
    public <U> U searchValues(long parallelismThreshold,
                              Function<? super V, ? extends U> searchFunction) {
        if (searchFunction == null) throw new NullPointerException();
        return new SearchValuesTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             searchFunction, new AtomicReference<U>()).invoke();
    }

    /**
     * Returns the result of accumulating all values using the
     * given reducer to combine values, or null if none.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param reducer a commutative associative combining function
     * @return the result of accumulating all values
     * @since 1.8
     */
    public V reduceValues(long parallelismThreshold,
                          BiFunction<? super V, ? super V, ? extends V> reducer) {
        if (reducer == null) throw new NullPointerException();
        return new ReduceValuesTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all values using the given reducer to combine values, or
     * null if none.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element, or null if there is no transformation (in
     * which case it is not combined)
     * @param reducer a commutative associative combining function
     * @param <U> the return type of the transformer
     * @return the result of accumulating the given transformation
     * of all values
     * @since 1.8
     */
    public <U> U reduceValues(long parallelismThreshold,
                              Function<? super V, ? extends U> transformer,
                              BiFunction<? super U, ? super U, ? extends U> reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceValuesTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all values using the given reducer to combine values,
     * and the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all values
     * @since 1.8
     */
    public double reduceValuesToDouble(long parallelismThreshold,
                                       ToDoubleFunction<? super V> transformer,
                                       double basis,
                                       DoubleBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceValuesToDoubleTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all values using the given reducer to combine values,
     * and the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all values
     * @since 1.8
     */
    public long reduceValuesToLong(long parallelismThreshold,
                                   ToLongFunction<? super V> transformer,
                                   long basis,
                                   LongBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceValuesToLongTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all values using the given reducer to combine values,
     * and the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all values
     * @since 1.8
     */
    public int reduceValuesToInt(long parallelismThreshold,
                                 ToIntFunction<? super V> transformer,
                                 int basis,
                                 IntBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceValuesToIntTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Performs the given action for each entry.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param action the action
     * @since 1.8
     */
    public void forEachEntry(long parallelismThreshold,
                             Consumer<? super Entry<K,V>> action) {
        if (action == null) throw new NullPointerException();
        new ForEachEntryTask<K,V>(null, batchFor(parallelismThreshold), 0, readTick(), table,
                                  action).invoke();
    }

    /**
     * Performs the given action for each non-null transformation
     * of each entry.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element, or null if there is no transformation (in
     * which case the action is not applied)
     * @param action the action
     * @param <U> the return type of the transformer
     * @since 1.8
     */
    public <U> void forEachEntry(long parallelismThreshold,
                                 Function<Entry<K,V>, ? extends U> transformer,
                                 Consumer<? super U> action) {
        if (transformer == null || action == null)
            throw new NullPointerException();
        new ForEachTransformedEntryTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             transformer, action).invoke();
    }

    /**
     * Returns a non-null result from applying the given search
     * function on each entry, or null if none.  Upon success,
     * further element processing is suppressed and the results of
     * any other parallel invocations of the search function are
     * ignored.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param searchFunction a function returning a non-null
     * result on success, else null
     * @param <U> the return type of the search function
     * @return a non-null result from applying the given search
     * function on each entry, or null if none
     * @since 1.8
     */
    public <U> U searchEntries(long parallelismThreshold,
                               Function<Entry<K,V>, ? extends U> searchFunction) {
        if (searchFunction == null) throw new NullPointerException();
        return new SearchEntriesTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             searchFunction, new AtomicReference<U>()).invoke();
    }

    /**
     * Returns the result of accumulating all entries using the
     * given reducer to combine values, or null if none.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param reducer a commutative associative combining function
     * @return the result of accumulating all entries
     * @since 1.8
     */
    public Entry<K,V> reduceEntries(long parallelismThreshold,
                                        BiFunction<Entry<K,V>, Entry<K,V>, ? extends Entry<K,V>> reducer) {
        if (reducer == null) throw new NullPointerException();
        return new ReduceEntriesTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all entries using the given reducer to combine values,
     * or null if none.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element, or null if there is no transformation (in
     * which case it is not combined)
     * @param reducer a commutative associative combining function
     * @param <U> the return type of the transformer
     * @return the result of accumulating the given transformation
     * of all entries
     * @since 1.8
     */
    public <U> U reduceEntries(long parallelismThreshold,
                               Function<Entry<K,V>, ? extends U> transformer,
                               BiFunction<? super U, ? super U, ? extends U> reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceEntriesTask<K,V,U>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all entries using the given reducer to combine values,
     * and the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all entries
     * @since 1.8
     */
    public double reduceEntriesToDouble(long parallelismThreshold,
                                        ToDoubleFunction<Entry<K,V>> transformer,
                                        double basis,
                                        DoubleBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceEntriesToDoubleTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all entries using the given reducer to combine values,
     * and the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all entries
     * @since 1.8
     */
    public long reduceEntriesToLong(long parallelismThreshold,
                                    ToLongFunction<Entry<K,V>> transformer,
                                    long basis,
                                    LongBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceEntriesToLongTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }

    /**
     * Returns the result of accumulating the given transformation
     * of all entries using the given reducer to combine values,
     * and the given basis as an identity value.
     *
     * @param parallelismThreshold the (estimated) number of elements
     * needed for this operation to be executed in parallel
     * @param transformer a function returning the transformation
     * for an element
     * @param basis the identity (initial default value) for the reduction
     * @param reducer a commutative associative combining function
     * @return the result of accumulating the given transformation
     * of all entries
     * @since 1.8
     */
    public int reduceEntriesToInt(long parallelismThreshold,
                                  ToIntFunction<Entry<K,V>> transformer,
                                  int basis,
                                  IntBinaryOperator reducer) {
        if (transformer == null || reducer == null)
            throw new NullPointerException();
        return new MapReduceEntriesToIntTask<K,V>
            (null, batchFor(parallelismThreshold), 0, readTick(), table,
             null, transformer, basis, reducer).invoke();
    }


    /* ----------------Views -------------- */

    /**
     * Base class for views.
     */
    abstract static sealed class CollectionView<K,V,E>
        implements Collection<E>, Serializable permits EntrySetView, KeySetView, ValuesView {
        private static final long serialVersionUID = 7249069246763182397L;
        final ObservableConcurrentHashMap<K,V> map;
        CollectionView(ObservableConcurrentHashMap<K,V> map)  { this.map = map; }

        /**
         * Returns the map backing this view.
         *
         * @return the map backing this view
         */
        public ObservableConcurrentHashMap<K,V> getMap() { return map; }

        /**
         * Removes all of the elements from this view, by removing all
         * the mappings from the map backing this view.
         */
        public final void clear()      { map.clear(); }
        public final int size()        { return map.size(); }
        public final boolean isEmpty() { return map.isEmpty(); }

        // implementations below rely on concrete classes supplying these
        // abstract methods
        /**
         * Returns an iterator over the elements in this collection.
         *
         * <p>The returned iterator is
         * <a href="package-summary.html#Weakly"><i>weakly consistent</i></a>.
         *
         * @return an iterator over the elements in this collection
         */
        public abstract Iterator<E> iterator();
        public abstract boolean contains(Object o);
        public abstract boolean remove(Object o);

        private static final String OOME_MSG = "Required array size too large";

        public final Object[] toArray() {
            long sz = map.mappingCount();
            if (sz > MAX_ARRAY_SIZE)
                throw new OutOfMemoryError(OOME_MSG);
            int n = (int)sz;
            Object[] r = new Object[n];
            int i = 0;
            for (E e : this) {
                if (i == n) {
                    if (n >= MAX_ARRAY_SIZE)
                        throw new OutOfMemoryError(OOME_MSG);
                    if (n >= MAX_ARRAY_SIZE - (MAX_ARRAY_SIZE >>> 1) - 1)
                        n = MAX_ARRAY_SIZE;
                    else
                        n += (n >>> 1) + 1;
                    r = Arrays.copyOf(r, n);
                }
                r[i++] = e;
            }
            return (i == n) ? r : Arrays.copyOf(r, i);
        }

        @SuppressWarnings("unchecked")
        public final <T> T[] toArray(T[] a) {
            long sz = map.mappingCount();
            if (sz > MAX_ARRAY_SIZE)
                throw new OutOfMemoryError(OOME_MSG);
            int m = (int)sz;
            T[] r = (a.length >= m) ? a :
                (T[])java.lang.reflect.Array
                .newInstance(a.getClass().getComponentType(), m);
            int n = r.length;
            int i = 0;
            for (E e : this) {
                if (i == n) {
                    if (n >= MAX_ARRAY_SIZE)
                        throw new OutOfMemoryError(OOME_MSG);
                    if (n >= MAX_ARRAY_SIZE - (MAX_ARRAY_SIZE >>> 1) - 1)
                        n = MAX_ARRAY_SIZE;
                    else
                        n += (n >>> 1) + 1;
                    r = Arrays.copyOf(r, n);
                }
                r[i++] = (T)e;
            }
            if (a == r && i < n) {
                r[i] = null; // null-terminate
                return r;
            }
            return (i == n) ? r : Arrays.copyOf(r, i);
        }

        /**
         * Returns a string representation of this collection.
         * The string representation consists of the string representations
         * of the collection's elements in the order they are returned by
         * its iterator, enclosed in square brackets ({@code "[]"}).
         * Adjacent elements are separated by the characters {@code ", "}
         * (comma and space).  Elements are converted to strings as by
         * {@link String#valueOf(Object)}.
         *
         * @return a string representation of this collection
         */
        public final String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append('[');
            Iterator<E> it = iterator();
            if (it.hasNext()) {
                for (;;) {
                    Object e = it.next();
                    sb.append(e == this ? "(this Collection)" : e);
                    if (!it.hasNext())
                        break;
                    sb.append(',').append(' ');
                }
            }
            return sb.append(']').toString();
        }

        public final boolean containsAll(Collection<?> c) {
            if (c != this) {
                for (Object e : c) {
                    if (e == null || !contains(e))
                        return false;
                }
            }
            return true;
        }

        public boolean removeAll(Collection<?> c) {
            if (c == null) throw new NullPointerException();
            boolean modified = false;
            // Use (c instanceof Set) as a hint that lookup in c is as
            // efficient as this view
            Node<K,V>[] t;
            if ((t = map.table) == null) {
                return false;
            } else if (c instanceof Set<?> && c.size() > t.length) {
                for (Iterator<?> it = iterator(); it.hasNext(); ) {
                    if (c.contains(it.next())) {
                        it.remove();
                        modified = true;
                    }
                }
            } else {
                for (Object e : c)
                    modified |= remove(e);
            }
            return modified;
        }

        public final boolean retainAll(Collection<?> c) {
            if (c == null) throw new NullPointerException();
            boolean modified = false;
            for (Iterator<E> it = iterator(); it.hasNext();) {
                if (!c.contains(it.next())) {
                    it.remove();
                    modified = true;
                }
            }
            return modified;
        }

    }

    /**
     * A view of a ObservableConcurrentHashMap as a {@link Set} of keys, in
     * which additions may optionally be enabled by mapping to a
     * common value.  This class cannot be directly instantiated.
     * See {@link #keySet() keySet()},
     * {@link #keySet(Object) keySet(V)},
     * {@link #newKeySet() newKeySet()},
     * {@link #newKeySet(int) newKeySet(int)}.
     *
     * @param <K> the type of keys
     * @param <V> the type of values in the backing map
     *
     * @since 1.8
     */
    public static final class KeySetView<K,V> extends CollectionView<K,V,K>
        implements Set<K>, Serializable {
        private static final long serialVersionUID = 7249069246763182397L;
        /** @serial */
        @SuppressWarnings("serial") // Conditionally serializable
        private final V value;
        KeySetView(ObservableConcurrentHashMap<K,V> map, V value) {  // non-public
            super(map);
            this.value = value;
        }

        /**
         * Returns the default mapped value for additions,
         * or {@code null} if additions are not supported.
         *
         * @return the default mapped value for additions, or {@code null}
         * if not supported
         */
        public V getMappedValue() { return value; }

        /**
         * {@inheritDoc}
         * @throws NullPointerException if the specified key is null
         */
        public boolean contains(Object o) { return map.containsKey(o); }

        /**
         * Removes the key from this map view, by removing the key (and its
         * corresponding value) from the backing map.  This method does
         * nothing if the key is not in the map.
         *
         * @param  o the key to be removed from the backing map
         * @return {@code true} if the backing map contained the specified key
         * @throws NullPointerException if the specified key is null
         */
        public boolean remove(Object o) { return map.remove(o) != null; }

        /**
         * @return an iterator over the keys of the backing map
         */
        public Iterator<K> iterator() {
            Node<K,V>[] t;
            ObservableConcurrentHashMap<K,V> m = map;
            int f = (t = m.table) == null ? 0 : t.length;
            return new KeyIterator<K,V>(t, f, 0, f, m);
        }

        /**
         * Adds the specified key to this set view by mapping the key to
         * the default mapped value in the backing map, if defined.
         *
         * @param e key to be added
         * @return {@code true} if this set changed as a result of the call
         * @throws NullPointerException if the specified key is null
         * @throws UnsupportedOperationException if no default mapped value
         * for additions was provided
         */
        public boolean add(K e) {
            V v;
            if ((v = value) == null)
                throw new UnsupportedOperationException();
            return map.addIfAbsent(e, v);
        }

        /**
         * Adds all of the elements in the specified collection to this set,
         * as if by calling {@link #add} on each one.
         *
         * @param c the elements to be inserted into this set
         * @return {@code true} if this set changed as a result of the call
         * @throws NullPointerException if the collection or any of its
         * elements are {@code null}
         * @throws UnsupportedOperationException if no default mapped value
         * for additions was provided
         */
        public boolean addAll(Collection<? extends K> c) {
            boolean added = false;
            V v;
            if ((v = value) == null)
                throw new UnsupportedOperationException();
            for (K e : c) {
                if (map.addIfAbsent(e, v))
                    added = true;
            }
            return added;
        }

        public int hashCode() {
            int h = 0;
            for (K e : this)
                h += e.hashCode();
            return h;
        }

        public boolean equals(Object o) {
            Set<?> c;
            return ((o instanceof Set) &&
                    ((c = (Set<?>)o) == this ||
                     (containsAll(c) && c.containsAll(this))));
        }

        public Spliterator<K> spliterator() {
            Node<K,V>[] t;
            ObservableConcurrentHashMap<K,V> m = map;
            long n = m.sumCount();
            int f = (t = m.table) == null ? 0 : t.length;
            return m.withTick(new KeySpliterator<K,V>(t, f, 0, f, n < 0L ? 0L : n));
        }

        public void forEach(Consumer<? super K> action) {
            if (action == null) throw new NullPointerException();
            Node<K,V>[] t;
            if ((t = map.table) != null) {
                Traverser<K,V> it = map.withTick(new Traverser<K,V>(t, t.length, 0, t.length));
                for (Node<K,V> p; (p = it.advance()) != null; )
                    action.accept(p.key);
            }
        }
    }

    /**
     * A view of a ObservableConcurrentHashMap as a {@link Collection} of
     * values, in which additions are disabled. This class cannot be
     * directly instantiated. See {@link #values()}.
     */
    static final class ValuesView<K,V> extends CollectionView<K,V,V>
        implements Collection<V>, Serializable {
        private static final long serialVersionUID = 2249069246763182397L;
        ValuesView(ObservableConcurrentHashMap<K,V> map) { super(map); }
        public final boolean contains(Object o) {
            return map.containsValue(o);
        }

        public final boolean remove(Object o) {
            if (o != null) {
                for (Iterator<V> it = iterator(); it.hasNext();) {
                    if (o.equals(it.next())) {
                        it.remove();
                        return true;
                    }
                }
            }
            return false;
        }

        public final Iterator<V> iterator() {
            ObservableConcurrentHashMap<K,V> m = map;
            Node<K,V>[] t;
            int f = (t = m.table) == null ? 0 : t.length;
            return new ValueIterator<K,V>(t, f, 0, f, m);
        }

        public final boolean add(V e) {
            throw new UnsupportedOperationException();
        }
        public final boolean addAll(Collection<? extends V> c) {
            throw new UnsupportedOperationException();
        }

        @Override public boolean removeAll(Collection<?> c) {
            if (c == null) throw new NullPointerException();
            boolean modified = false;
            for (Iterator<V> it = iterator(); it.hasNext();) {
                if (c.contains(it.next())) {
                    it.remove();
                    modified = true;
                }
            }
            return modified;
        }

        public boolean removeIf(Predicate<? super V> filter) {
            return map.removeValueIf(filter);
        }

        public Spliterator<V> spliterator() {
            Node<K,V>[] t;
            ObservableConcurrentHashMap<K,V> m = map;
            long n = m.sumCount();
            int f = (t = m.table) == null ? 0 : t.length;
            return m.withTick(new ValueSpliterator<K,V>(t, f, 0, f, n < 0L ? 0L : n));
        }

        public void forEach(Consumer<? super V> action) {
            if (action == null) throw new NullPointerException();
            Node<K,V>[] t;
            if ((t = map.table) != null) {
                Traverser<K,V> it = map.withTick(new Traverser<K,V>(t, t.length, 0, t.length));
                for (Node<K,V> p; (p = it.advance()) != null; )
                    action.accept(p.val);
            }
        }
    }

    /**
     * A view of a ObservableConcurrentHashMap as a {@link Set} of (key, value)
     * entries.  This class cannot be directly instantiated. See
     * {@link #entrySet()}.
     */
    static final class EntrySetView<K,V> extends CollectionView<K,V, Entry<K,V>>
        implements Set<Entry<K,V>>, Serializable {
        private static final long serialVersionUID = 2249069246763182397L;
        EntrySetView(ObservableConcurrentHashMap<K,V> map) { super(map); }

        public boolean contains(Object o) {
            Object k, v, r; Entry<?,?> e;
            return ((o instanceof Map.Entry) &&
                    (k = (e = (Entry<?,?>)o).getKey()) != null &&
                    (r = map.get(k)) != null &&
                    (v = e.getValue()) != null &&
                    (v == r || v.equals(r)));
        }

        public boolean remove(Object o) {
            Object k, v; Entry<?,?> e;
            return ((o instanceof Map.Entry) &&
                    (k = (e = (Entry<?,?>)o).getKey()) != null &&
                    (v = e.getValue()) != null &&
                    map.remove(k, v));
        }

        /**
         * @return an iterator over the entries of the backing map
         */
        public Iterator<Entry<K,V>> iterator() {
            ObservableConcurrentHashMap<K,V> m = map;
            Node<K,V>[] t;
            int f = (t = m.table) == null ? 0 : t.length;
            return new EntryIterator<K,V>(t, f, 0, f, m);
        }

        public boolean add(Entry<K,V> e) {
            return map.putReportingAdded(e.getKey(), e.getValue());
        }

        public boolean addAll(Collection<? extends Entry<K,V>> c) {
            boolean added = false;
            for (Entry<K,V> e : c) {
                if (add(e))
                    added = true;
            }
            return added;
        }

        public boolean removeIf(Predicate<? super Entry<K,V>> filter) {
            return map.removeEntryIf(filter);
        }

        public final int hashCode() {
            int h = 0;
            Node<K,V>[] t;
            if ((t = map.table) != null) {
                Traverser<K,V> it = map.withTick(new Traverser<K,V>(t, t.length, 0, t.length));
                for (Node<K,V> p; (p = it.advance()) != null; ) {
                    h += p.hashCode();
                }
            }
            return h;
        }

        public final boolean equals(Object o) {
            Set<?> c;
            return ((o instanceof Set) &&
                    ((c = (Set<?>)o) == this ||
                     (containsAll(c) && c.containsAll(this))));
        }

        public Spliterator<Entry<K,V>> spliterator() {
            Node<K,V>[] t;
            ObservableConcurrentHashMap<K,V> m = map;
            long n = m.sumCount();
            int f = (t = m.table) == null ? 0 : t.length;
            return m.withTick(new EntrySpliterator<K,V>(t, f, 0, f, n < 0L ? 0L : n, m));
        }

        public void forEach(Consumer<? super Entry<K,V>> action) {
            if (action == null) throw new NullPointerException();
            Node<K,V>[] t;
            if ((t = map.table) != null) {
                Traverser<K,V> it = map.withTick(new Traverser<K,V>(t, t.length, 0, t.length));
                for (Node<K,V> p; (p = it.advance()) != null; )
                    action.accept(new MapEntry<K,V>(p.key, p.val, map));
            }
        }

    }

    // -------------------------------------------------------

    /**
     * Base class for bulk tasks. Repeats some fields and code from
     * class Traverser, because we need to subclass CountedCompleter.
     */
    @SuppressWarnings("serial")
    abstract static class BulkTask<K,V,R> extends CountedCompleter<R> {
        Node<K,V>[] tab;        // same as Traverser
        Node<K,V> next;
        TableStack<K,V> stack, spare;
        int index;
        int baseIndex;
        int baseLimit;
        final int baseSize;
        int batch;              // split control
        final int expiryTick;   // same as Traverser; set once (constructor)

        /*
         * For a root task (par == null) the limit argument f is not used
         * as a limit (the whole table is covered); root call sites pass
         * the map's expiry tick snapshot in it instead (readTick()).
         */
        BulkTask(BulkTask<K,V,?> par, int b, int i, int f, Node<K,V>[] t) {
            super(par);
            this.batch = b;
            this.expiryTick = (par == null) ? f : par.expiryTick;
            this.index = this.baseIndex = i;
            if ((this.tab = t) == null)
                this.baseSize = this.baseLimit = 0;
            else if (par == null)
                this.baseSize = this.baseLimit = t.length;
            else {
                this.baseLimit = f;
                this.baseSize = par.baseSize;
            }
        }

        /**
         * Same as Traverser version. A map without TTL entries (expiry
         * tick snapshot 0) takes the unmodified JDK loop: an expiry check
         * per node, even one that short-circuits, costs up to 30 % in
         * tight bulk reductions (design §6.2).
         */
        final Node<K,V> advance() {
            return (expiryTick == 0) ? advanceAll() : advanceLive();
        }

        /** The JDK loop: no node can be expired. */
        private Node<K,V> advanceAll() {
            Node<K,V> e;
            if ((e = next) != null)
                e = e.next;
            for (;;) {
                Node<K,V>[] t; int i, n;
                if (e != null)
                    return next = e;
                if (baseIndex >= baseLimit || (t = tab) == null ||
                    (n = t.length) <= (i = index) || i < 0)
                    return next = null;
                if ((e = tabAt(t, i)) != null && e.hash < 0) {
                    if (e instanceof ForwardingNode) {
                        tab = ((ForwardingNode<K,V>)e).nextTable;
                        e = null;
                        pushState(t, i, n);
                        continue;
                    }
                    else if (e instanceof TreeBin)
                        e = ((TreeBin<K,V>)e).first;
                    else
                        e = null;
                }
                if (stack != null)
                    recoverState(n);
                else if ((index = i + baseSize) >= n)
                    index = ++baseIndex;
            }
        }

        /** As advanceAll, skipping expired entries (reads only hide, design §6.2). */
        private Node<K,V> advanceLive() {
            Node<K,V> e;
            if ((e = next) != null)
                e = e.next;
            for (;;) {
                Node<K,V>[] t; int i, n;
                if (e != null) {
                    if (!expiredAt(deadlineOf(e), expiryTick))
                        return next = e;
                    e = e.next;         // skip an expired entry (reads only hide, design §6.2)
                    continue;
                }
                if (baseIndex >= baseLimit || (t = tab) == null ||
                    (n = t.length) <= (i = index) || i < 0)
                    return next = null;
                if ((e = tabAt(t, i)) != null && e.hash < 0) {
                    if (e instanceof ForwardingNode) {
                        tab = ((ForwardingNode<K,V>)e).nextTable;
                        e = null;
                        pushState(t, i, n);
                        continue;
                    }
                    else if (e instanceof TreeBin)
                        e = ((TreeBin<K,V>)e).first;
                    else
                        e = null;
                }
                if (stack != null)
                    recoverState(n);
                else if ((index = i + baseSize) >= n)
                    index = ++baseIndex;
            }
        }

        private void pushState(Node<K,V>[] t, int i, int n) {
            TableStack<K,V> s = spare;
            if (s != null)
                spare = s.next;
            else
                s = new TableStack<K,V>();
            s.tab = t;
            s.length = n;
            s.index = i;
            s.next = stack;
            stack = s;
        }

        private void recoverState(int n) {
            TableStack<K,V> s; int len;
            while ((s = stack) != null && (index += (len = s.length)) >= n) {
                n = len;
                index = s.index;
                tab = s.tab;
                s.tab = null;
                TableStack<K,V> next = s.next;
                s.next = spare; // save for reuse
                stack = next;
                spare = s;
            }
            if (s == null && (index += baseSize) >= n)
                index = ++baseIndex;
        }
    }

    /*
     * Task classes. Coded in a regular but ugly format/style to
     * simplify checks that each variant differs in the right way from
     * others. The null screenings exist because compilers cannot tell
     * that we've already null-checked task arguments, so we force
     * simplest hoisted bypass to help avoid convoluted traps.
     */
    @SuppressWarnings("serial")
    static final class ForEachKeyTask<K,V>
        extends BulkTask<K,V,Void> {
        final Consumer<? super K> action;
        ForEachKeyTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             Consumer<? super K> action) {
            super(p, b, i, f, t);
            this.action = action;
        }
        public final void compute() {
            final Consumer<? super K> action;
            if ((action = this.action) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    new ForEachKeyTask<K,V>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         action).fork();
                }
                for (Node<K,V> p; (p = advance()) != null;)
                    action.accept(p.key);
                propagateCompletion();
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ForEachValueTask<K,V>
        extends BulkTask<K,V,Void> {
        final Consumer<? super V> action;
        ForEachValueTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             Consumer<? super V> action) {
            super(p, b, i, f, t);
            this.action = action;
        }
        public final void compute() {
            final Consumer<? super V> action;
            if ((action = this.action) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    new ForEachValueTask<K,V>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         action).fork();
                }
                for (Node<K,V> p; (p = advance()) != null;)
                    action.accept(p.val);
                propagateCompletion();
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ForEachEntryTask<K,V>
        extends BulkTask<K,V,Void> {
        final Consumer<? super Entry<K,V>> action;
        ForEachEntryTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             Consumer<? super Entry<K,V>> action) {
            super(p, b, i, f, t);
            this.action = action;
        }
        public final void compute() {
            final Consumer<? super Entry<K,V>> action;
            if ((action = this.action) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    new ForEachEntryTask<K,V>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         action).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    action.accept(p);
                propagateCompletion();
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ForEachMappingTask<K,V>
        extends BulkTask<K,V,Void> {
        final BiConsumer<? super K, ? super V> action;
        ForEachMappingTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             BiConsumer<? super K,? super V> action) {
            super(p, b, i, f, t);
            this.action = action;
        }
        public final void compute() {
            final BiConsumer<? super K, ? super V> action;
            if ((action = this.action) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    new ForEachMappingTask<K,V>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         action).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    action.accept(p.key, p.val);
                propagateCompletion();
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ForEachTransformedKeyTask<K,V,U>
        extends BulkTask<K,V,Void> {
        final Function<? super K, ? extends U> transformer;
        final Consumer<? super U> action;
        ForEachTransformedKeyTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             Function<? super K, ? extends U> transformer, Consumer<? super U> action) {
            super(p, b, i, f, t);
            this.transformer = transformer; this.action = action;
        }
        public final void compute() {
            final Function<? super K, ? extends U> transformer;
            final Consumer<? super U> action;
            if ((transformer = this.transformer) != null &&
                (action = this.action) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    new ForEachTransformedKeyTask<K,V,U>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         transformer, action).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; ) {
                    U u;
                    if ((u = transformer.apply(p.key)) != null)
                        action.accept(u);
                }
                propagateCompletion();
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ForEachTransformedValueTask<K,V,U>
        extends BulkTask<K,V,Void> {
        final Function<? super V, ? extends U> transformer;
        final Consumer<? super U> action;
        ForEachTransformedValueTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             Function<? super V, ? extends U> transformer, Consumer<? super U> action) {
            super(p, b, i, f, t);
            this.transformer = transformer; this.action = action;
        }
        public final void compute() {
            final Function<? super V, ? extends U> transformer;
            final Consumer<? super U> action;
            if ((transformer = this.transformer) != null &&
                (action = this.action) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    new ForEachTransformedValueTask<K,V,U>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         transformer, action).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; ) {
                    U u;
                    if ((u = transformer.apply(p.val)) != null)
                        action.accept(u);
                }
                propagateCompletion();
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ForEachTransformedEntryTask<K,V,U>
        extends BulkTask<K,V,Void> {
        final Function<Entry<K,V>, ? extends U> transformer;
        final Consumer<? super U> action;
        ForEachTransformedEntryTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             Function<Entry<K,V>, ? extends U> transformer, Consumer<? super U> action) {
            super(p, b, i, f, t);
            this.transformer = transformer; this.action = action;
        }
        public final void compute() {
            final Function<Entry<K,V>, ? extends U> transformer;
            final Consumer<? super U> action;
            if ((transformer = this.transformer) != null &&
                (action = this.action) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    new ForEachTransformedEntryTask<K,V,U>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         transformer, action).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; ) {
                    U u;
                    if ((u = transformer.apply(p)) != null)
                        action.accept(u);
                }
                propagateCompletion();
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ForEachTransformedMappingTask<K,V,U>
        extends BulkTask<K,V,Void> {
        final BiFunction<? super K, ? super V, ? extends U> transformer;
        final Consumer<? super U> action;
        ForEachTransformedMappingTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             BiFunction<? super K, ? super V, ? extends U> transformer,
             Consumer<? super U> action) {
            super(p, b, i, f, t);
            this.transformer = transformer; this.action = action;
        }
        public final void compute() {
            final BiFunction<? super K, ? super V, ? extends U> transformer;
            final Consumer<? super U> action;
            if ((transformer = this.transformer) != null &&
                (action = this.action) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    new ForEachTransformedMappingTask<K,V,U>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         transformer, action).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; ) {
                    U u;
                    if ((u = transformer.apply(p.key, p.val)) != null)
                        action.accept(u);
                }
                propagateCompletion();
            }
        }
    }

    @SuppressWarnings("serial")
    static final class SearchKeysTask<K,V,U>
        extends BulkTask<K,V,U> {
        final Function<? super K, ? extends U> searchFunction;
        final AtomicReference<U> result;
        SearchKeysTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             Function<? super K, ? extends U> searchFunction,
             AtomicReference<U> result) {
            super(p, b, i, f, t);
            this.searchFunction = searchFunction; this.result = result;
        }
        public final U getRawResult() { return result.get(); }
        public final void compute() {
            final Function<? super K, ? extends U> searchFunction;
            final AtomicReference<U> result;
            if ((searchFunction = this.searchFunction) != null &&
                (result = this.result) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    if (result.get() != null)
                        return;
                    addToPendingCount(1);
                    new SearchKeysTask<K,V,U>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         searchFunction, result).fork();
                }
                while (result.get() == null) {
                    U u;
                    Node<K,V> p;
                    if ((p = advance()) == null) {
                        propagateCompletion();
                        break;
                    }
                    if ((u = searchFunction.apply(p.key)) != null) {
                        if (result.compareAndSet(null, u))
                            quietlyCompleteRoot();
                        break;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class SearchValuesTask<K,V,U>
        extends BulkTask<K,V,U> {
        final Function<? super V, ? extends U> searchFunction;
        final AtomicReference<U> result;
        SearchValuesTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             Function<? super V, ? extends U> searchFunction,
             AtomicReference<U> result) {
            super(p, b, i, f, t);
            this.searchFunction = searchFunction; this.result = result;
        }
        public final U getRawResult() { return result.get(); }
        public final void compute() {
            final Function<? super V, ? extends U> searchFunction;
            final AtomicReference<U> result;
            if ((searchFunction = this.searchFunction) != null &&
                (result = this.result) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    if (result.get() != null)
                        return;
                    addToPendingCount(1);
                    new SearchValuesTask<K,V,U>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         searchFunction, result).fork();
                }
                while (result.get() == null) {
                    U u;
                    Node<K,V> p;
                    if ((p = advance()) == null) {
                        propagateCompletion();
                        break;
                    }
                    if ((u = searchFunction.apply(p.val)) != null) {
                        if (result.compareAndSet(null, u))
                            quietlyCompleteRoot();
                        break;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class SearchEntriesTask<K,V,U>
        extends BulkTask<K,V,U> {
        final Function<Entry<K,V>, ? extends U> searchFunction;
        final AtomicReference<U> result;
        SearchEntriesTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             Function<Entry<K,V>, ? extends U> searchFunction,
             AtomicReference<U> result) {
            super(p, b, i, f, t);
            this.searchFunction = searchFunction; this.result = result;
        }
        public final U getRawResult() { return result.get(); }
        public final void compute() {
            final Function<Entry<K,V>, ? extends U> searchFunction;
            final AtomicReference<U> result;
            if ((searchFunction = this.searchFunction) != null &&
                (result = this.result) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    if (result.get() != null)
                        return;
                    addToPendingCount(1);
                    new SearchEntriesTask<K,V,U>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         searchFunction, result).fork();
                }
                while (result.get() == null) {
                    U u;
                    Node<K,V> p;
                    if ((p = advance()) == null) {
                        propagateCompletion();
                        break;
                    }
                    if ((u = searchFunction.apply(p)) != null) {
                        if (result.compareAndSet(null, u))
                            quietlyCompleteRoot();
                        return;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class SearchMappingsTask<K,V,U>
        extends BulkTask<K,V,U> {
        final BiFunction<? super K, ? super V, ? extends U> searchFunction;
        final AtomicReference<U> result;
        SearchMappingsTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             BiFunction<? super K, ? super V, ? extends U> searchFunction,
             AtomicReference<U> result) {
            super(p, b, i, f, t);
            this.searchFunction = searchFunction; this.result = result;
        }
        public final U getRawResult() { return result.get(); }
        public final void compute() {
            final BiFunction<? super K, ? super V, ? extends U> searchFunction;
            final AtomicReference<U> result;
            if ((searchFunction = this.searchFunction) != null &&
                (result = this.result) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    if (result.get() != null)
                        return;
                    addToPendingCount(1);
                    new SearchMappingsTask<K,V,U>
                        (this, batch >>>= 1, baseLimit = h, f, tab,
                         searchFunction, result).fork();
                }
                while (result.get() == null) {
                    U u;
                    Node<K,V> p;
                    if ((p = advance()) == null) {
                        propagateCompletion();
                        break;
                    }
                    if ((u = searchFunction.apply(p.key, p.val)) != null) {
                        if (result.compareAndSet(null, u))
                            quietlyCompleteRoot();
                        break;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ReduceKeysTask<K,V>
        extends BulkTask<K,V,K> {
        final BiFunction<? super K, ? super K, ? extends K> reducer;
        K result;
        ReduceKeysTask<K,V> rights, nextRight;
        ReduceKeysTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             ReduceKeysTask<K,V> nextRight,
             BiFunction<? super K, ? super K, ? extends K> reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.reducer = reducer;
        }
        public final K getRawResult() { return result; }
        public final void compute() {
            final BiFunction<? super K, ? super K, ? extends K> reducer;
            if ((reducer = this.reducer) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new ReduceKeysTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, reducer)).fork();
                }
                K r = null;
                for (Node<K,V> p; (p = advance()) != null; ) {
                    K u = p.key;
                    r = (r == null) ? u : u == null ? r : reducer.apply(r, u);
                }
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    ReduceKeysTask<K,V>
                        t = (ReduceKeysTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        K tr, sr;
                        if ((sr = s.result) != null)
                            t.result = (((tr = t.result) == null) ? sr :
                                        reducer.apply(tr, sr));
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ReduceValuesTask<K,V>
        extends BulkTask<K,V,V> {
        final BiFunction<? super V, ? super V, ? extends V> reducer;
        V result;
        ReduceValuesTask<K,V> rights, nextRight;
        ReduceValuesTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             ReduceValuesTask<K,V> nextRight,
             BiFunction<? super V, ? super V, ? extends V> reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.reducer = reducer;
        }
        public final V getRawResult() { return result; }
        public final void compute() {
            final BiFunction<? super V, ? super V, ? extends V> reducer;
            if ((reducer = this.reducer) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new ReduceValuesTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, reducer)).fork();
                }
                V r = null;
                for (Node<K,V> p; (p = advance()) != null; ) {
                    V v = p.val;
                    r = (r == null) ? v : reducer.apply(r, v);
                }
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    ReduceValuesTask<K,V>
                        t = (ReduceValuesTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        V tr, sr;
                        if ((sr = s.result) != null)
                            t.result = (((tr = t.result) == null) ? sr :
                                        reducer.apply(tr, sr));
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class ReduceEntriesTask<K,V>
        extends BulkTask<K,V, Entry<K,V>> {
        final BiFunction<Entry<K,V>, Entry<K,V>, ? extends Entry<K,V>> reducer;
        Entry<K,V> result;
        ReduceEntriesTask<K,V> rights, nextRight;
        ReduceEntriesTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             ReduceEntriesTask<K,V> nextRight,
             BiFunction<Entry<K,V>, Entry<K,V>, ? extends Entry<K,V>> reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.reducer = reducer;
        }
        public final Entry<K,V> getRawResult() { return result; }
        public final void compute() {
            final BiFunction<Entry<K,V>, Entry<K,V>, ? extends Entry<K,V>> reducer;
            if ((reducer = this.reducer) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new ReduceEntriesTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, reducer)).fork();
                }
                Entry<K,V> r = null;
                for (Node<K,V> p; (p = advance()) != null; )
                    r = (r == null) ? p : reducer.apply(r, p);
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    ReduceEntriesTask<K,V>
                        t = (ReduceEntriesTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        Entry<K,V> tr, sr;
                        if ((sr = s.result) != null)
                            t.result = (((tr = t.result) == null) ? sr :
                                        reducer.apply(tr, sr));
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceKeysTask<K,V,U>
        extends BulkTask<K,V,U> {
        final Function<? super K, ? extends U> transformer;
        final BiFunction<? super U, ? super U, ? extends U> reducer;
        U result;
        MapReduceKeysTask<K,V,U> rights, nextRight;
        MapReduceKeysTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceKeysTask<K,V,U> nextRight,
             Function<? super K, ? extends U> transformer,
             BiFunction<? super U, ? super U, ? extends U> reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.reducer = reducer;
        }
        public final U getRawResult() { return result; }
        public final void compute() {
            final Function<? super K, ? extends U> transformer;
            final BiFunction<? super U, ? super U, ? extends U> reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceKeysTask<K,V,U>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, reducer)).fork();
                }
                U r = null;
                for (Node<K,V> p; (p = advance()) != null; ) {
                    U u;
                    if ((u = transformer.apply(p.key)) != null)
                        r = (r == null) ? u : reducer.apply(r, u);
                }
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceKeysTask<K,V,U>
                        t = (MapReduceKeysTask<K,V,U>)c,
                        s = t.rights;
                    while (s != null) {
                        U tr, sr;
                        if ((sr = s.result) != null)
                            t.result = (((tr = t.result) == null) ? sr :
                                        reducer.apply(tr, sr));
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceValuesTask<K,V,U>
        extends BulkTask<K,V,U> {
        final Function<? super V, ? extends U> transformer;
        final BiFunction<? super U, ? super U, ? extends U> reducer;
        U result;
        MapReduceValuesTask<K,V,U> rights, nextRight;
        MapReduceValuesTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceValuesTask<K,V,U> nextRight,
             Function<? super V, ? extends U> transformer,
             BiFunction<? super U, ? super U, ? extends U> reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.reducer = reducer;
        }
        public final U getRawResult() { return result; }
        public final void compute() {
            final Function<? super V, ? extends U> transformer;
            final BiFunction<? super U, ? super U, ? extends U> reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceValuesTask<K,V,U>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, reducer)).fork();
                }
                U r = null;
                for (Node<K,V> p; (p = advance()) != null; ) {
                    U u;
                    if ((u = transformer.apply(p.val)) != null)
                        r = (r == null) ? u : reducer.apply(r, u);
                }
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceValuesTask<K,V,U>
                        t = (MapReduceValuesTask<K,V,U>)c,
                        s = t.rights;
                    while (s != null) {
                        U tr, sr;
                        if ((sr = s.result) != null)
                            t.result = (((tr = t.result) == null) ? sr :
                                        reducer.apply(tr, sr));
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceEntriesTask<K,V,U>
        extends BulkTask<K,V,U> {
        final Function<Entry<K,V>, ? extends U> transformer;
        final BiFunction<? super U, ? super U, ? extends U> reducer;
        U result;
        MapReduceEntriesTask<K,V,U> rights, nextRight;
        MapReduceEntriesTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceEntriesTask<K,V,U> nextRight,
             Function<Entry<K,V>, ? extends U> transformer,
             BiFunction<? super U, ? super U, ? extends U> reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.reducer = reducer;
        }
        public final U getRawResult() { return result; }
        public final void compute() {
            final Function<Entry<K,V>, ? extends U> transformer;
            final BiFunction<? super U, ? super U, ? extends U> reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceEntriesTask<K,V,U>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, reducer)).fork();
                }
                U r = null;
                for (Node<K,V> p; (p = advance()) != null; ) {
                    U u;
                    if ((u = transformer.apply(p)) != null)
                        r = (r == null) ? u : reducer.apply(r, u);
                }
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceEntriesTask<K,V,U>
                        t = (MapReduceEntriesTask<K,V,U>)c,
                        s = t.rights;
                    while (s != null) {
                        U tr, sr;
                        if ((sr = s.result) != null)
                            t.result = (((tr = t.result) == null) ? sr :
                                        reducer.apply(tr, sr));
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceMappingsTask<K,V,U>
        extends BulkTask<K,V,U> {
        final BiFunction<? super K, ? super V, ? extends U> transformer;
        final BiFunction<? super U, ? super U, ? extends U> reducer;
        U result;
        MapReduceMappingsTask<K,V,U> rights, nextRight;
        MapReduceMappingsTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceMappingsTask<K,V,U> nextRight,
             BiFunction<? super K, ? super V, ? extends U> transformer,
             BiFunction<? super U, ? super U, ? extends U> reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.reducer = reducer;
        }
        public final U getRawResult() { return result; }
        public final void compute() {
            final BiFunction<? super K, ? super V, ? extends U> transformer;
            final BiFunction<? super U, ? super U, ? extends U> reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceMappingsTask<K,V,U>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, reducer)).fork();
                }
                U r = null;
                for (Node<K,V> p; (p = advance()) != null; ) {
                    U u;
                    if ((u = transformer.apply(p.key, p.val)) != null)
                        r = (r == null) ? u : reducer.apply(r, u);
                }
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceMappingsTask<K,V,U>
                        t = (MapReduceMappingsTask<K,V,U>)c,
                        s = t.rights;
                    while (s != null) {
                        U tr, sr;
                        if ((sr = s.result) != null)
                            t.result = (((tr = t.result) == null) ? sr :
                                        reducer.apply(tr, sr));
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceKeysToDoubleTask<K,V>
        extends BulkTask<K,V,Double> {
        final ToDoubleFunction<? super K> transformer;
        final DoubleBinaryOperator reducer;
        final double basis;
        double result;
        MapReduceKeysToDoubleTask<K,V> rights, nextRight;
        MapReduceKeysToDoubleTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceKeysToDoubleTask<K,V> nextRight,
             ToDoubleFunction<? super K> transformer,
             double basis,
             DoubleBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Double getRawResult() { return result; }
        public final void compute() {
            final ToDoubleFunction<? super K> transformer;
            final DoubleBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                double r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceKeysToDoubleTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsDouble(r, transformer.applyAsDouble(p.key));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceKeysToDoubleTask<K,V>
                        t = (MapReduceKeysToDoubleTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsDouble(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceValuesToDoubleTask<K,V>
        extends BulkTask<K,V,Double> {
        final ToDoubleFunction<? super V> transformer;
        final DoubleBinaryOperator reducer;
        final double basis;
        double result;
        MapReduceValuesToDoubleTask<K,V> rights, nextRight;
        MapReduceValuesToDoubleTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceValuesToDoubleTask<K,V> nextRight,
             ToDoubleFunction<? super V> transformer,
             double basis,
             DoubleBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Double getRawResult() { return result; }
        public final void compute() {
            final ToDoubleFunction<? super V> transformer;
            final DoubleBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                double r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceValuesToDoubleTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsDouble(r, transformer.applyAsDouble(p.val));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceValuesToDoubleTask<K,V>
                        t = (MapReduceValuesToDoubleTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsDouble(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceEntriesToDoubleTask<K,V>
        extends BulkTask<K,V,Double> {
        final ToDoubleFunction<Entry<K,V>> transformer;
        final DoubleBinaryOperator reducer;
        final double basis;
        double result;
        MapReduceEntriesToDoubleTask<K,V> rights, nextRight;
        MapReduceEntriesToDoubleTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceEntriesToDoubleTask<K,V> nextRight,
             ToDoubleFunction<Entry<K,V>> transformer,
             double basis,
             DoubleBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Double getRawResult() { return result; }
        public final void compute() {
            final ToDoubleFunction<Entry<K,V>> transformer;
            final DoubleBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                double r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceEntriesToDoubleTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsDouble(r, transformer.applyAsDouble(p));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceEntriesToDoubleTask<K,V>
                        t = (MapReduceEntriesToDoubleTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsDouble(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceMappingsToDoubleTask<K,V>
        extends BulkTask<K,V,Double> {
        final ToDoubleBiFunction<? super K, ? super V> transformer;
        final DoubleBinaryOperator reducer;
        final double basis;
        double result;
        MapReduceMappingsToDoubleTask<K,V> rights, nextRight;
        MapReduceMappingsToDoubleTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceMappingsToDoubleTask<K,V> nextRight,
             ToDoubleBiFunction<? super K, ? super V> transformer,
             double basis,
             DoubleBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Double getRawResult() { return result; }
        public final void compute() {
            final ToDoubleBiFunction<? super K, ? super V> transformer;
            final DoubleBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                double r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceMappingsToDoubleTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsDouble(r, transformer.applyAsDouble(p.key, p.val));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceMappingsToDoubleTask<K,V>
                        t = (MapReduceMappingsToDoubleTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsDouble(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceKeysToLongTask<K,V>
        extends BulkTask<K,V,Long> {
        final ToLongFunction<? super K> transformer;
        final LongBinaryOperator reducer;
        final long basis;
        long result;
        MapReduceKeysToLongTask<K,V> rights, nextRight;
        MapReduceKeysToLongTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceKeysToLongTask<K,V> nextRight,
             ToLongFunction<? super K> transformer,
             long basis,
             LongBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Long getRawResult() { return result; }
        public final void compute() {
            final ToLongFunction<? super K> transformer;
            final LongBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                long r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceKeysToLongTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsLong(r, transformer.applyAsLong(p.key));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceKeysToLongTask<K,V>
                        t = (MapReduceKeysToLongTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsLong(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceValuesToLongTask<K,V>
        extends BulkTask<K,V,Long> {
        final ToLongFunction<? super V> transformer;
        final LongBinaryOperator reducer;
        final long basis;
        long result;
        MapReduceValuesToLongTask<K,V> rights, nextRight;
        MapReduceValuesToLongTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceValuesToLongTask<K,V> nextRight,
             ToLongFunction<? super V> transformer,
             long basis,
             LongBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Long getRawResult() { return result; }
        public final void compute() {
            final ToLongFunction<? super V> transformer;
            final LongBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                long r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceValuesToLongTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsLong(r, transformer.applyAsLong(p.val));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceValuesToLongTask<K,V>
                        t = (MapReduceValuesToLongTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsLong(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceEntriesToLongTask<K,V>
        extends BulkTask<K,V,Long> {
        final ToLongFunction<Entry<K,V>> transformer;
        final LongBinaryOperator reducer;
        final long basis;
        long result;
        MapReduceEntriesToLongTask<K,V> rights, nextRight;
        MapReduceEntriesToLongTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceEntriesToLongTask<K,V> nextRight,
             ToLongFunction<Entry<K,V>> transformer,
             long basis,
             LongBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Long getRawResult() { return result; }
        public final void compute() {
            final ToLongFunction<Entry<K,V>> transformer;
            final LongBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                long r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceEntriesToLongTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsLong(r, transformer.applyAsLong(p));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceEntriesToLongTask<K,V>
                        t = (MapReduceEntriesToLongTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsLong(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceMappingsToLongTask<K,V>
        extends BulkTask<K,V,Long> {
        final ToLongBiFunction<? super K, ? super V> transformer;
        final LongBinaryOperator reducer;
        final long basis;
        long result;
        MapReduceMappingsToLongTask<K,V> rights, nextRight;
        MapReduceMappingsToLongTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceMappingsToLongTask<K,V> nextRight,
             ToLongBiFunction<? super K, ? super V> transformer,
             long basis,
             LongBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Long getRawResult() { return result; }
        public final void compute() {
            final ToLongBiFunction<? super K, ? super V> transformer;
            final LongBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                long r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceMappingsToLongTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsLong(r, transformer.applyAsLong(p.key, p.val));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceMappingsToLongTask<K,V>
                        t = (MapReduceMappingsToLongTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsLong(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceKeysToIntTask<K,V>
        extends BulkTask<K,V,Integer> {
        final ToIntFunction<? super K> transformer;
        final IntBinaryOperator reducer;
        final int basis;
        int result;
        MapReduceKeysToIntTask<K,V> rights, nextRight;
        MapReduceKeysToIntTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceKeysToIntTask<K,V> nextRight,
             ToIntFunction<? super K> transformer,
             int basis,
             IntBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Integer getRawResult() { return result; }
        public final void compute() {
            final ToIntFunction<? super K> transformer;
            final IntBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                int r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceKeysToIntTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsInt(r, transformer.applyAsInt(p.key));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceKeysToIntTask<K,V>
                        t = (MapReduceKeysToIntTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsInt(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceValuesToIntTask<K,V>
        extends BulkTask<K,V,Integer> {
        final ToIntFunction<? super V> transformer;
        final IntBinaryOperator reducer;
        final int basis;
        int result;
        MapReduceValuesToIntTask<K,V> rights, nextRight;
        MapReduceValuesToIntTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceValuesToIntTask<K,V> nextRight,
             ToIntFunction<? super V> transformer,
             int basis,
             IntBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Integer getRawResult() { return result; }
        public final void compute() {
            final ToIntFunction<? super V> transformer;
            final IntBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                int r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceValuesToIntTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsInt(r, transformer.applyAsInt(p.val));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceValuesToIntTask<K,V>
                        t = (MapReduceValuesToIntTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsInt(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceEntriesToIntTask<K,V>
        extends BulkTask<K,V,Integer> {
        final ToIntFunction<Entry<K,V>> transformer;
        final IntBinaryOperator reducer;
        final int basis;
        int result;
        MapReduceEntriesToIntTask<K,V> rights, nextRight;
        MapReduceEntriesToIntTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceEntriesToIntTask<K,V> nextRight,
             ToIntFunction<Entry<K,V>> transformer,
             int basis,
             IntBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Integer getRawResult() { return result; }
        public final void compute() {
            final ToIntFunction<Entry<K,V>> transformer;
            final IntBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                int r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceEntriesToIntTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsInt(r, transformer.applyAsInt(p));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceEntriesToIntTask<K,V>
                        t = (MapReduceEntriesToIntTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsInt(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    @SuppressWarnings("serial")
    static final class MapReduceMappingsToIntTask<K,V>
        extends BulkTask<K,V,Integer> {
        final ToIntBiFunction<? super K, ? super V> transformer;
        final IntBinaryOperator reducer;
        final int basis;
        int result;
        MapReduceMappingsToIntTask<K,V> rights, nextRight;
        MapReduceMappingsToIntTask
            (BulkTask<K,V,?> p, int b, int i, int f, Node<K,V>[] t,
             MapReduceMappingsToIntTask<K,V> nextRight,
             ToIntBiFunction<? super K, ? super V> transformer,
             int basis,
             IntBinaryOperator reducer) {
            super(p, b, i, f, t); this.nextRight = nextRight;
            this.transformer = transformer;
            this.basis = basis; this.reducer = reducer;
        }
        public final Integer getRawResult() { return result; }
        public final void compute() {
            final ToIntBiFunction<? super K, ? super V> transformer;
            final IntBinaryOperator reducer;
            if ((transformer = this.transformer) != null &&
                (reducer = this.reducer) != null) {
                int r = this.basis;
                for (int i = baseIndex, f, h; batch > 0 &&
                         (h = ((f = baseLimit) + i) >>> 1) > i;) {
                    addToPendingCount(1);
                    (rights = new MapReduceMappingsToIntTask<K,V>
                     (this, batch >>>= 1, baseLimit = h, f, tab,
                      rights, transformer, r, reducer)).fork();
                }
                for (Node<K,V> p; (p = advance()) != null; )
                    r = reducer.applyAsInt(r, transformer.applyAsInt(p.key, p.val));
                result = r;
                CountedCompleter<?> c;
                for (c = firstComplete(); c != null; c = c.nextComplete()) {
                    @SuppressWarnings("unchecked")
                    MapReduceMappingsToIntTask<K,V>
                        t = (MapReduceMappingsToIntTask<K,V>)c,
                        s = t.rights;
                    while (s != null) {
                        t.result = reducer.applyAsInt(t.result, s.result);
                        s = t.rights = s.nextRight;
                    }
                }
            }
        }
    }

    // Replacements for package-private java.util.concurrent APIs that are
    // not accessible outside that package.

    /**
     * Copied from java.util.concurrent.Helpers#mapEntryToString.
     * An implementation of Map.Entry.toString().
     */
    private static String mapEntryToString(Object key, Object val) {
        final String k, v;
        final int klen, vlen;
        final char[] chars =
            new char[(klen = (k = objectToString(key)).length()) +
                     (vlen = (v = objectToString(val)).length()) + 1];
        k.getChars(0, klen, chars, 0);
        chars[klen] = '=';
        v.getChars(0, vlen, chars, klen + 1);
        return new String(chars);
    }

    /** Copied from java.util.concurrent.Helpers#objectToString. */
    private static String objectToString(Object x) {
        // Extreme compatibility with StringBuilder.append(null)
        String s;
        return (x == null || (s = x.toString()) == null) ? "null" : s;
    }

    /**
     * ThreadLocalRandom probe access, as done by
     * java.util.concurrent.atomic.Striped64.
     */
    private static final JavaUtilConcurrentTLRAccess TLR =
        SharedSecrets.getJavaUtilConcurrentTLRAccess();

    /**
     * Returns the ThreadLocalRandom probe value for the current carrier thread.
     */
    private static int getProbe() {
        return TLR.getThreadLocalRandomProbe();
    }

    /**
     * Pseudo-randomly advances and records the given probe value for the
     * given carrier thread.
     */
    private static int advanceProbe(int probe) {
        return TLR.advanceThreadLocalRandomProbe(probe);
    }

    // Unsafe mechanics
    private static final Unsafe U = Unsafe.getUnsafe();
    private static final long SIZECTL
        = U.objectFieldOffset(ObservableConcurrentHashMap.class, "sizeCtl");
    private static final long TRANSFERINDEX
        = U.objectFieldOffset(ObservableConcurrentHashMap.class, "transferIndex");
    private static final long BASECOUNT
        = U.objectFieldOffset(ObservableConcurrentHashMap.class, "baseCount");
    private static final long CELLSBUSY
        = U.objectFieldOffset(ObservableConcurrentHashMap.class, "cellsBusy");
    private static final long CELLVALUE
        = U.objectFieldOffset(CounterCellValue.class, "value");
    private static final long INDEX
        = U.objectFieldOffset(ObservableConcurrentHashMap.class, "index");
    private static final long REJECTEDINSERTS
        = U.objectFieldOffset(ObservableConcurrentHashMap.class, "rejectedInserts");
    // TimedNode fields: use only on references typed TimedNode (see TimedNode)
    private static final long NEXTEXPIRY
        = U.objectFieldOffset(TimedNode.class, "nextExpiry");
    private static final long DEADLINE
        = U.objectFieldOffset(TimedNode.class, "deadline");
    private static final long LISTENERS
        = U.objectFieldOffset(ObservableConcurrentHashMap.class, "listeners");
    private static final long INTAKEHEAD
        = U.objectFieldOffset(IntakeHeadValue.class, "head");
    private static final long DRAINSTATUS
        = U.objectFieldOffset(WheelGate.class, "drainStatus");
    private static final long DUE
        = U.objectFieldOffset(WheelGate.class, "due");
    private static final long ABASE = U.arrayBaseOffset(Node[].class);
    private static final int ASHIFT;

    static {
        int scale = U.arrayIndexScale(Node[].class);
        if ((scale & (scale - 1)) != 0)
            throw new ExceptionInInitializerError("array index scale not a power of two");
        ASHIFT = 31 - Integer.numberOfLeadingZeros(scale);

        // Reduce the risk of rare disastrous classloading in first call to
        // LockSupport.park: https://bugs.openjdk.org/browse/JDK-8074773
        Class<?> ensureLoaded = LockSupport.class;

        // Eager class load observed to help JIT during startup
        ensureLoaded = ReservationNode.class;
    }
}
