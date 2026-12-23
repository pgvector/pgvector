#include "postgres.h"

#include <math.h>

#include "access/genam.h"
#include "access/generic_xlog.h"
#include "common/hashfn.h"
#include "fmgr.h"
#include "hnsw.h"
#include "lib/pairingheap.h"
#include "nodes/pg_list.h"
#include "port/atomics.h"
#include "sparsevec.h"
#include "storage/bufmgr.h"
#include "storage/freespace.h"
#include "utils/datum.h"
#include "utils/float.h"
#include "utils/fmgrprotos.h"
#include "utils/memdebug.h"
#include "utils/rel.h"
#include "vector.h"

#if PG_VERSION_NUM >= 160000
#include "varatt.h"
#endif

#ifdef HNSW_USE_READ_STREAM
#include "storage/read_stream.h"
#elif defined(HNSW_USE_PREFETCH)
#include "utils/spccache.h"
#endif

#if PG_VERSION_NUM < 170000
static inline uint64
murmurhash64(uint64 data)
{
	uint64		h = data;

	h ^= h >> 33;
	h *= 0xff51afd7ed558ccd;
	h ^= h >> 33;
	h *= 0xc4ceb9fe1a85ec53;
	h ^= h >> 33;

	return h;
}
#endif

/* TID hash table */
static uint32
hash_tid(ItemPointerData tid)
{
	union
	{
		uint64		i;
		ItemPointerData tid;
	}			x;

	/* Initialize unused bytes */
	x.i = 0;
	x.tid = tid;

	return murmurhash64(x.i);
}

#define SH_PREFIX		tidhash
#define SH_ELEMENT_TYPE	TidHashEntry
#define SH_KEY_TYPE		ItemPointerData
#define	SH_KEY			tid
#define SH_HASH_KEY(tb, key)	hash_tid(key)
#define SH_EQUAL(tb, a, b)		ItemPointerEquals(&a, &b)
#define	SH_SCOPE		extern
#define SH_DEFINE
#include "lib/simplehash.h"

/* Pointer hash table */
static uint32
hash_pointer(uintptr_t ptr)
{
#if SIZEOF_VOID_P == 8
	return murmurhash64((uint64) ptr);
#else
	return murmurhash32((uint32) ptr);
#endif
}

#define SH_PREFIX		pointerhash
#define SH_ELEMENT_TYPE	PointerHashEntry
#define SH_KEY_TYPE		uintptr_t
#define	SH_KEY			ptr
#define SH_HASH_KEY(tb, key)	hash_pointer(key)
#define SH_EQUAL(tb, a, b)		(a == b)
#define	SH_SCOPE		extern
#define SH_DEFINE
#include "lib/simplehash.h"

/* Offset hash table */
static uint32
hash_offset(Size offset)
{
#if SIZEOF_SIZE_T == 8
	return murmurhash64((uint64) offset);
#else
	return murmurhash32((uint32) offset);
#endif
}

#define SH_PREFIX		offsethash
#define SH_ELEMENT_TYPE	OffsetHashEntry
#define SH_KEY_TYPE		Size
#define	SH_KEY			offset
#define SH_HASH_KEY(tb, key)	hash_offset(key)
#define SH_EQUAL(tb, a, b)		(a == b)
#define	SH_SCOPE		extern
#define SH_DEFINE
#include "lib/simplehash.h"

/*
 * Get the max number of connections in an upper layer for each element in the index
 */
int
HnswGetM(Relation index)
{
	HnswOptions *opts = (HnswOptions *) index->rd_options;

	if (opts)
		return opts->m;

	return HNSW_DEFAULT_M;
}

/*
 * Get the size of the dynamic candidate list in the index
 */
int
HnswGetEfConstruction(Relation index)
{
	HnswOptions *opts = (HnswOptions *) index->rd_options;

	if (opts)
		return opts->efConstruction;

	return HNSW_DEFAULT_EF_CONSTRUCTION;
}

/*
 * Get proc
 */
FmgrInfo *
HnswOptionalProcInfo(Relation index, uint16 procnum)
{
	if (!OidIsValid(index_getprocid(index, 1, procnum)))
		return NULL;

	return index_getprocinfo(index, 1, procnum);
}

/*
 * Init support functions
 */
void
HnswInitSupport(HnswSupport * support, Relation index)
{
	support->procinfo = index_getprocinfo(index, 1, HNSW_DISTANCE_PROC);
	support->collation = index->rd_indcollation[0];
	support->normprocinfo = HnswOptionalProcInfo(index, HNSW_NORM_PROC);
}

/*
 * Normalize value
 */
Datum
HnswNormValue(const HnswTypeInfo * typeInfo, Oid collation, Datum value)
{
	return DirectFunctionCall1Coll(typeInfo->normalize, collation, value);
}

/*
 * Check if non-zero norm
 */
bool
HnswCheckNorm(HnswSupport * support, Datum value)
{
	return DatumGetFloat8(FunctionCall1Coll(support->normprocinfo, support->collation, value)) > 0;
}

/*
 * New buffer
 */
Buffer
HnswNewBuffer(Relation index, ForkNumber forkNum)
{
#if PG_VERSION_NUM >= 160000
	return ExtendBufferedRel(BMR_REL(index), forkNum, NULL, EB_LOCK_FIRST | EB_SKIP_EXTENSION_LOCK);
#else
	Buffer		buf = ReadBufferExtended(index, forkNum, P_NEW, RBM_NORMAL, NULL);

	LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
	return buf;
#endif
}

/*
 * Init page
 */
void
HnswInitPage(Buffer buf, Page page)
{
	PageInit(page, BufferGetPageSize(buf), sizeof(HnswPageOpaqueData));
	HnswPageGetOpaque(page)->nextblkno = InvalidBlockNumber;
	HnswPageGetOpaque(page)->page_id = HNSW_PAGE_ID;
}

/*
 * Allocate a neighbor array
 */
HnswNeighborArray *
HnswInitNeighborArray(int lm, HnswAllocator * allocator)
{
	HnswNeighborArray *a = HnswAlloc(allocator, HNSW_NEIGHBOR_ARRAY_SIZE(lm));

	a->length = 0;
	a->closerSet = false;
	return a;
}

/*
 * Allocate neighbors
 */
void
HnswInitNeighbors(char *base, HnswElement element, int m, HnswAllocator * allocator)
{
	int			level = element->level;
	HnswNeighborArrayPtr *neighborList = (HnswNeighborArrayPtr *) HnswAlloc(allocator, mul_size(sizeof(HnswNeighborArrayPtr), add_size(level, 1)));

	HnswPtrStore(base, element->neighbors, neighborList);

	for (int lc = 0; lc <= level; lc++)
		HnswPtrStore(base, neighborList[lc], HnswInitNeighborArray(HnswGetLayerM(m, lc), allocator));
}

/*
 * Allocate memory from the allocator
 */
void *
HnswAlloc(HnswAllocator * allocator, Size size)
{
	if (allocator)
		return (*(allocator)->alloc) (size, (allocator)->state);

	return palloc(size);
}

/*
 * Allocate an element
 */
HnswElement
HnswInitElement(char *base, ItemPointer heaptid, int m, double ml, int maxLevel, HnswAllocator * allocator)
{
	HnswElement element = HnswAlloc(allocator, sizeof(HnswElementData));

	double		uniform = pg_prng_double(&pg_global_prng_state);
	int			level = uniform == 0.0 ? maxLevel : (int) (-log(uniform) * ml);

	/* Cap level */
	if (level > maxLevel)
		level = maxLevel;

	element->heaptidsLength = 0;
	HnswAddHeapTid(element, heaptid);

	element->level = level;
	element->deleted = 0;
	/* Start at one to make it easier to find issues */
	element->version = 1;

	HnswInitNeighbors(base, element, m, allocator);

	HnswPtrStore(base, element->value, (char *) NULL);

	return element;
}

/*
 * Add a heap TID to an element
 */
void
HnswAddHeapTid(HnswElement element, ItemPointer heaptid)
{
	/* Safety check */
	if (element->heaptidsLength >= HNSW_HEAPTIDS)
		elog(ERROR, "array full");

	element->heaptids[element->heaptidsLength++] = *heaptid;
}

/*
 * Allocate an element from block and offset numbers
 */
HnswElement
HnswInitElementFromBlock(BlockNumber blkno, OffsetNumber offno)
{
	HnswElement element = palloc_object(HnswElementData);
	char	   *base = NULL;

	element->blkno = blkno;
	element->offno = offno;
	HnswPtrStore(base, element->neighbors, (HnswNeighborArrayPtr *) NULL);
	HnswPtrStore(base, element->value, (char *) NULL);
	return element;
}

/*
 * Get the metapage info
 */
void
HnswGetMetaPageInfo(Relation index, int *m, int *dimensions, HnswElement * entryPoint)
{
	Buffer		buf;
	Page		page;
	HnswMetaPage metap;

	buf = ReadBuffer(index, HNSW_METAPAGE_BLKNO);
	LockBuffer(buf, BUFFER_LOCK_SHARE);
	page = BufferGetPage(buf);
	metap = HnswPageGetMeta(page);

	/* Safety check */
	if (unlikely(metap->magicNumber != HNSW_MAGIC_NUMBER))
		elog(ERROR, "hnsw index is not valid");

	if (m != NULL)
	{
		/* Safety check */
		if (metap->m < HNSW_MIN_M || metap->m > HNSW_MAX_M)
			elog(ERROR, "m is not valid");

		*m = metap->m;
	}

	if (dimensions != NULL)
	{
		/* Safety check */
		/* TODO Check max dimensions with type info */
		if (metap->dimensions < 1)
			elog(ERROR, "dimensions is not valid");

		*dimensions = metap->dimensions;
	}

	if (entryPoint != NULL)
	{
		if (BlockNumberIsValid(metap->entryBlkno))
		{
			/* Safety check */
			if (!OffsetNumberIsValid(metap->entryOffno))
				elog(ERROR, "entry point is not valid");

			/* Safety check */
			/* TODO Ensure m is checked */
			if (metap->entryLevel < 0 || metap->entryLevel > HnswGetMaxLevel(metap->m))
				elog(ERROR, "entry level is not valid");

			*entryPoint = HnswInitElementFromBlock(metap->entryBlkno, metap->entryOffno);
			(*entryPoint)->level = metap->entryLevel;
		}
		else
			*entryPoint = NULL;
	}

	UnlockReleaseBuffer(buf);
}

/*
 * Get the entry point
 */
HnswElement
HnswGetEntryPoint(Relation index)
{
	HnswElement entryPoint;

	HnswGetMetaPageInfo(index, NULL, NULL, &entryPoint);

	return entryPoint;
}

/*
 * Update the metapage info
 */
static void
HnswUpdateMetaPageInfo(Page page, int updateEntry, HnswElement entryPoint, BlockNumber insertPage)
{
	HnswMetaPage metap = HnswPageGetMeta(page);

	if (updateEntry)
	{
		if (entryPoint == NULL)
		{
			metap->entryBlkno = InvalidBlockNumber;
			metap->entryOffno = InvalidOffsetNumber;
			metap->entryLevel = -1;
		}
		else if (entryPoint->level > metap->entryLevel || updateEntry == HNSW_UPDATE_ENTRY_ALWAYS)
		{
			metap->entryBlkno = entryPoint->blkno;
			metap->entryOffno = entryPoint->offno;
			metap->entryLevel = entryPoint->level;
		}
	}

	if (BlockNumberIsValid(insertPage))
		metap->insertPage = insertPage;
}

/*
 * Update the metapage
 */
void
HnswUpdateMetaPage(Relation index, int updateEntry, HnswElement entryPoint, BlockNumber insertPage, ForkNumber forkNum, bool building)
{
	Buffer		buf;
	Page		page;
	GenericXLogState *state;

	buf = ReadBufferExtended(index, forkNum, HNSW_METAPAGE_BLKNO, RBM_NORMAL, NULL);
	LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
	if (building)
	{
		state = NULL;
		page = BufferGetPage(buf);
	}
	else
	{
		state = GenericXLogStart(index);
		page = GenericXLogRegisterBuffer(state, buf, 0);
	}

	HnswUpdateMetaPageInfo(page, updateEntry, entryPoint, insertPage);

	if (building)
		MarkBufferDirty(buf);
	else
		GenericXLogFinish(state);
	UnlockReleaseBuffer(buf);
}

/*
 * Form index value
 */
bool
HnswFormIndexValue(Datum *out, Datum *values, bool *isnull, const HnswTypeInfo * typeInfo, HnswSupport * support)
{
	/* Detoast once for all calls */
	Datum		value = PointerGetDatum(PG_DETOAST_DATUM(values[0]));

	/* Check value */
	if (typeInfo->checkValue != NULL)
		typeInfo->checkValue(DatumGetPointer(value));

	/* Normalize if needed */
	if (support->normprocinfo != NULL)
	{
		if (!HnswCheckNorm(support, value))
			return false;

		value = HnswNormValue(typeInfo, support->collation, value);
	}

	*out = value;

	return true;
}

/*
 * Set element tuple, except for neighbor info
 */
void
HnswSetElementTuple(char *base, HnswElementTuple etup, HnswElement element)
{
	Pointer		valuePtr = HnswPtrAccess(base, element->value);

	etup->type = HNSW_ELEMENT_TUPLE_TYPE;
	etup->level = element->level;
	etup->deleted = 0;
	etup->version = element->version;
	for (int i = 0; i < HNSW_HEAPTIDS; i++)
	{
		if (i < element->heaptidsLength)
			etup->heaptids[i] = element->heaptids[i];
		else
			ItemPointerSetInvalid(&etup->heaptids[i]);
	}
	memcpy(&etup->data, valuePtr, VARSIZE_ANY(valuePtr));
}

/*
 * Set neighbor tuple
 */
void
HnswSetNeighborTuple(char *base, HnswNeighborTuple ntup, HnswElement e, int m)
{
	int			idx = 0;

	ntup->type = HNSW_NEIGHBOR_TUPLE_TYPE;

	for (int lc = e->level; lc >= 0; lc--)
	{
		HnswNeighborArray *neighbors = HnswGetNeighbors(base, e, lc);
		int			lm = HnswGetLayerM(m, lc);

		for (int i = 0; i < lm; i++)
		{
			ItemPointer indextid = &ntup->indextids[idx++];

			if (i < neighbors->length)
			{
				HnswCandidate *hc = &neighbors->items[i];
				HnswElement hce = HnswPtrAccess(base, hc->element);

				ItemPointerSet(indextid, hce->blkno, hce->offno);
			}
			else
				ItemPointerSetInvalid(indextid);
		}
	}

	ntup->count = idx;
	ntup->version = e->version;
}

/*
 * Load an element from a tuple
 */
void
HnswLoadElementFromTuple(HnswElement element, HnswElementTuple etup, bool loadHeaptids, bool loadVec)
{
	element->level = etup->level;
	element->deleted = etup->deleted;
	element->version = etup->version;
	element->neighborPage = ItemPointerGetBlockNumber(&etup->neighbortid);
	element->neighborOffno = ItemPointerGetOffsetNumber(&etup->neighbortid);
	element->heaptidsLength = 0;

	if (loadHeaptids)
	{
		for (int i = 0; i < HNSW_HEAPTIDS; i++)
		{
			/* Can stop at first invalid */
			if (!ItemPointerIsValid(&etup->heaptids[i]))
				break;

			HnswAddHeapTid(element, &etup->heaptids[i]);
		}
	}

	if (loadVec)
	{
		char	   *base = NULL;
		Datum		value = datumCopy(PointerGetDatum(&etup->data), false, -1);

		HnswPtrStore(base, element->value, (char *) DatumGetPointer(value));
	}
}

/*
 * Calculate the distance between values
 */
static inline double
HnswGetDistance(Datum a, Datum b, HnswSupport * support)
{
	return DatumGetFloat8(FunctionCall2Coll(support->procinfo, support->collation, a, b));
}

/*
 * Load an element and optionally get its distance from q
 */
static void
HnswLoadElementImpl(Buffer buf, OffsetNumber offno, double *distance, HnswQuery * q, Relation index, HnswSupport * support, bool loadVec, double *maxDistance, HnswElement * element, bool vacuuming, bool skipDeleted)
{
	Page		page;
	HnswElementTuple etup;

	/* Read tuple */
	LockBuffer(buf, BUFFER_LOCK_SHARE);
	page = BufferGetPage(buf);
	etup = HnswGetElementTuple(page, offno);

	/* Handle deleted */
	if (unlikely(etup->deleted))
	{
		if (skipDeleted)
		{
			UnlockReleaseBuffer(buf);
			return;
		}

		elog(ERROR, "cannot load deleted element");
	}

	/* Calculate distance */
	if (distance != NULL)
	{
		if (DatumGetPointer(q->value) == NULL)
			*distance = 0;
		else
			*distance = HnswGetDistance(q->value, PointerGetDatum(&etup->data), support);
	}

	/* Load element */
	if (distance == NULL || maxDistance == NULL || float8_lt(*distance, *maxDistance))
	{
		if (*element == NULL)
			*element = HnswInitElementFromBlock(BufferGetBlockNumber(buf), offno);

		HnswLoadElementFromTuple(*element, etup, true, vacuuming ? ItemPointerIsValid(&etup->heaptids[0]) : loadVec);
	}

	UnlockReleaseBuffer(buf);
}

/*
 * Load an element and optionally get its distance from q
 */
void
HnswLoadElement(HnswElement element, double *distance, HnswQuery * q, Relation index, HnswSupport * support, bool loadVec)
{
	Buffer		buf = ReadBuffer(index, element->blkno);

	HnswLoadElementImpl(buf, element->offno, distance, q, index, support, loadVec, NULL, &element, false, false);
}

/*
 * Get the distance for an element
 */
static double
GetElementDistance(char *base, HnswElement element, HnswQuery * q, HnswSupport * support)
{
	Datum		value = HnswGetValue(base, element);

	return HnswGetDistance(q->value, value, support);
}

/*
 * Allocate a search candidate
 */
static HnswSearchCandidate *
HnswInitSearchCandidate(char *base, HnswElement element, double distance)
{
	HnswSearchCandidate *sc = palloc_object(HnswSearchCandidate);

	HnswPtrStore(base, sc->element, element);
	sc->distance = distance;
	return sc;
}

/*
 * Create a candidate for the entry point
 */
HnswSearchCandidate *
HnswEntryCandidate(char *base, HnswElement entryPoint, HnswQuery * q, Relation index, HnswSupport * support, bool loadVec)
{
	bool		inMemory = index == NULL;
	double		distance;

	if (inMemory)
		distance = GetElementDistance(base, entryPoint, q, support);
	else
		HnswLoadElement(entryPoint, &distance, q, index, support, loadVec);

	return HnswInitSearchCandidate(base, entryPoint, distance);
}

/*
 * Compare candidate distances
 */
static int
CompareNearestCandidates(const pairingheap_node *a, const pairingheap_node *b, void *arg)
{
	if (float8_lt(HnswGetSearchCandidateConst(c_node, a)->distance, HnswGetSearchCandidateConst(c_node, b)->distance))
		return 1;

	if (float8_gt(HnswGetSearchCandidateConst(c_node, a)->distance, HnswGetSearchCandidateConst(c_node, b)->distance))
		return -1;

	return 0;
}

/*
 * Compare discarded candidate distances
 */
static int
CompareNearestDiscardedCandidates(const pairingheap_node *a, const pairingheap_node *b, void *arg)
{
	if (float8_lt(HnswGetSearchCandidateConst(w_node, a)->distance, HnswGetSearchCandidateConst(w_node, b)->distance))
		return 1;

	if (float8_gt(HnswGetSearchCandidateConst(w_node, a)->distance, HnswGetSearchCandidateConst(w_node, b)->distance))
		return -1;

	return 0;
}

/*
 * Compare candidate distances
 */
static int
CompareFurthestCandidates(const pairingheap_node *a, const pairingheap_node *b, void *arg)
{
	if (float8_lt(HnswGetSearchCandidateConst(w_node, a)->distance, HnswGetSearchCandidateConst(w_node, b)->distance))
		return -1;

	if (float8_gt(HnswGetSearchCandidateConst(w_node, a)->distance, HnswGetSearchCandidateConst(w_node, b)->distance))
		return 1;

	return 0;
}

/*
 * Init visited
 */
static inline void
InitVisited(char *base, visited_hash * v, bool inMemory, int ef, int m)
{
	if (!inMemory)
		v->tids = tidhash_create(CurrentMemoryContext, ef * m * 2, NULL);
	else if (base != NULL)
		v->offsets = offsethash_create(CurrentMemoryContext, ef * m * 2, NULL);
	else
		v->pointers = pointerhash_create(CurrentMemoryContext, ef * m * 2, NULL);
}

/*
 * Add to visited
 */
static inline void
AddToVisited(char *base, visited_hash * v, HnswElementPtr elementPtr, bool inMemory, bool *found)
{
	if (!inMemory)
	{
		HnswElement element = HnswPtrAccess(base, elementPtr);
		ItemPointerData indextid;

		ItemPointerSet(&indextid, element->blkno, element->offno);
		tidhash_insert(v->tids, indextid, found);
	}
	else if (base != NULL)
	{
		HnswElement element = HnswPtrAccess(base, elementPtr);

		offsethash_insert_hash(v->offsets, HnswPtrOffset(elementPtr), element->hash, found);
	}
	else
	{
		HnswElement element = HnswPtrAccess(base, elementPtr);

		pointerhash_insert_hash(v->pointers, (uintptr_t) HnswPtrPointer(elementPtr), element->hash, found);
	}
}

/*
 * Count element towards ef
 */
static inline bool
CountElement(HnswElement skipElement, HnswElement e)
{
	if (skipElement == NULL)
		return true;

	/* Ensure does not access heaptidsLength during in-memory build */
	pg_memory_barrier();

	/* Keep scan-build happy on Mac x86-64 */
	Assert(e);

	return e->heaptidsLength != 0;
}

/*
 * Load unvisited neighbors from memory
 */
static void
HnswLoadUnvisitedFromMemory(char *base, HnswElement element, HnswUnvisited * unvisited, int *unvisitedLength, int unvisitedCapacity, visited_hash * v, int lc, HnswNeighborArray * localNeighborhood, Size neighborhoodSize)
{
	/* Get the neighborhood at layer lc */
	HnswNeighborArray *neighborhood = HnswGetNeighbors(base, element, lc);

	/* Copy neighborhood to local memory */
	LWLockAcquire(&element->lock, LW_SHARED);
	memcpy(localNeighborhood, neighborhood, neighborhoodSize);
	LWLockRelease(&element->lock);

	*unvisitedLength = 0;

	for (int i = 0; i < localNeighborhood->length; i++)
	{
		HnswCandidate *hc = &localNeighborhood->items[i];
		bool		found;

		AddToVisited(base, v, hc->element, true, &found);

		if (!found)
		{
			/* Safety check */
			if (*unvisitedLength >= unvisitedCapacity)
				elog(ERROR, "array full");

			unvisited[(*unvisitedLength)++].element = HnswPtrAccess(base, hc->element);
		}
	}
}

#if defined(__GNUC__) || defined(__clang__)
#define HnswPrefetch(addr) __builtin_prefetch((addr), 0, 3)
#else
#define HnswPrefetch(addr) ((void) 0)
#endif

#if defined(__aarch64__)
#define HNSW_SW_PREFETCH
#endif

#ifdef HNSW_SW_PREFETCH
#define HNSW_PREFETCH_DISTANCE 2

static pg_attribute_always_inline void
HnswPrefetchValue(char *base, HnswElement element)
{
	char	   *value = DatumGetPointer(HnswGetValue(base, element));

	if (value == NULL)
		return;

	HnswPrefetch(value);
	HnswPrefetch(value + 64);
	HnswPrefetch(value + 128);
	HnswPrefetch(value + 192);
}

static pg_attribute_always_inline void
HnswPrefetchItemId(Buffer buf, OffsetNumber offno)
{
	if (BufferIsValid(buf))
		HnswPrefetch(PageGetItemId(BufferGetPage(buf), offno));
}

static pg_attribute_always_inline void
HnswPrefetchTuple(Buffer buf, OffsetNumber offno)
{
	Page		page;
	char	   *tup;

	if (!BufferIsValid(buf))
		return;

	page = BufferGetPage(buf);
	tup = (char *) page + (ItemIdGetOffset(PageGetItemId(page, offno)) & (BLCKSZ - 1));

	HnswPrefetch(tup);
	HnswPrefetch(tup + 64);
	HnswPrefetch(tup + 128);
	HnswPrefetch(tup + 192);
}
#endif

/*
 * Load neighbor index TIDs
 */
bool
HnswLoadNeighborTids(HnswElement element, ItemPointerData *indextids, Relation index, int m, int lm, int lc)
{
	Buffer		buf;
	Page		page;
	HnswNeighborTuple ntup;
	Size		start;

	buf = ReadBuffer(index, element->neighborPage);
	LockBuffer(buf, BUFFER_LOCK_SHARE);
	page = BufferGetPage(buf);
	ntup = HnswGetNeighborTuple(page, element->neighborOffno);

	/*
	 * Ensure the neighbor tuple has not been deleted or replaced between
	 * index scan iterations
	 */
	if (ntup->version != element->version || ntup->count != (element->level + 2) * m)
	{
		UnlockReleaseBuffer(buf);
		return false;
	}

	/* Safety check */
	if (lc > element->level)
		elog(ERROR, "cannot load neighbors at level");

	/* Copy to minimize lock time */
	start = mul_size(element->level - lc, m);
	memcpy(indextids, ntup->indextids + start, mul_size(sizeof(ItemPointerData), lm));

	UnlockReleaseBuffer(buf);
	return true;
}

/*
 * Load unvisited neighbors from disk
 */
static void
HnswLoadUnvisitedFromDisk(HnswElement element, HnswUnvisited * unvisited, int *unvisitedLength, int unvisitedCapacity, visited_hash * v, Relation index, int m, int lm, int lc, HnswSearchState * searchState)
{
	ItemPointerData indextids[HNSW_MAX_M * 2];

	*unvisitedLength = 0;

	if (HnswLoadNeighborTids(element, indextids, index, m, lm, lc))
	{
		for (int i = 0; i < lm; i++)
		{
			ItemPointer indextid = &indextids[i];
			bool		found;

			if (!ItemPointerIsValid(indextid))
				break;

			tidhash_insert(v->tids, *indextid, &found);

			if (!found)
			{
				/* Safety check */
				if (*unvisitedLength >= unvisitedCapacity)
					elog(ERROR, "array full");

				unvisited[(*unvisitedLength)++].indextid = *indextid;
			}
		}
	}

#ifdef HNSW_USE_READ_STREAM
	/* Restore read-ahead distance */
	read_stream_resume(searchState->stream);
#endif
}

/*
 * Get next block number for search
 */
static inline BlockNumber
HnswSearchNextBlock(HnswSearchState * searchState, OffsetNumber *offno)
{
	HnswUnvisited *uv;

	if (searchState->visited >= searchState->unvisitedLength)
		return InvalidBlockNumber;

	uv = &searchState->unvisited[searchState->visited++];
	*offno = ItemPointerGetOffsetNumber(&uv->indextid);
	return ItemPointerGetBlockNumber(&uv->indextid);
}

#ifdef HNSW_USE_READ_STREAM
/*
 * Get next block number for read stream
 */
static BlockNumber
HnswReadStreamNextBlock(ReadStream *stream, void *callback_private_data, void *per_buffer_data)
{
	BlockNumber blkno = HnswSearchNextBlock((HnswSearchState *) callback_private_data, (OffsetNumber *) per_buffer_data);

	if (!BlockNumberIsValid(blkno))
		return read_stream_pause(stream);

	return blkno;
}
#endif

/*
 * Initialize the search state
 */
void
HnswInitSearchState(HnswSearchState * searchState, Relation index, bool maintenance)
{
#if defined(HNSW_USE_READ_STREAM) || defined(HNSW_USE_PREFETCH)
	bool		inMemory = index == NULL;
#endif

	searchState->index = index;

#ifdef HNSW_USE_READ_STREAM
	if (!inMemory)
	{
		int			flags = READ_STREAM_DEFAULT;

		if (maintenance)
			flags |= READ_STREAM_MAINTENANCE;

		searchState->stream = read_stream_begin_relation(flags, NULL, index, MAIN_FORKNUM, HnswReadStreamNextBlock, searchState, sizeof(OffsetNumber));
	}
	else
		searchState->stream = NULL;
#elif defined(HNSW_USE_PREFETCH)
	if (!inMemory)
	{
		int			ioConcurrency;
		int			capacity = HNSW_MAX_M * 2;

		if (maintenance)
			ioConcurrency = get_tablespace_maintenance_io_concurrency(index->rd_rel->reltablespace);
		else
			ioConcurrency = get_tablespace_io_concurrency(index->rd_rel->reltablespace);

		searchState->maxPrefetch = Min(Max(ioConcurrency, 0), capacity);
		searchState->prefetched = palloc_array_checked(ItemPointerData, capacity);
		searchState->prefetchedLength = 0;
		searchState->prefetchedCapacity = capacity;
		searchState->prefetchedVisited = 0;
		searchState->prefetchDone = false;
	}
	else
		searchState->prefetched = NULL;
#endif
}

/*
 * End the search state
 */
void
HnswEndSearchState(HnswSearchState * searchState)
{
#ifdef HNSW_USE_READ_STREAM
	if (searchState->stream != NULL)
		read_stream_end(searchState->stream);
#elif defined(HNSW_USE_PREFETCH)
	if (searchState->prefetched != NULL)
		pfree(searchState->prefetched);
#endif
}

/*
 * Read next buffer for search
 */
static inline Buffer
HnswSearchNextBuffer(HnswSearchState * searchState, OffsetNumber *offno)
{
#ifdef HNSW_USE_READ_STREAM
	Buffer		buf;
	void	   *offnoPtr;

	buf = read_stream_next_buffer(searchState->stream, &offnoPtr);

	if (BufferIsValid(buf))
		*offno = *((OffsetNumber *) offnoPtr);

	return buf;
#elif defined(HNSW_USE_PREFETCH)
	for (;;)
	{
		if (!searchState->prefetchDone)
		{
			BlockNumber blkno = HnswSearchNextBlock(searchState, offno);

			if (BlockNumberIsValid(blkno))
			{
				PrefetchBufferResult prefetchResult = PrefetchBuffer(searchState->index, MAIN_FORKNUM, blkno);
				Buffer		buf = prefetchResult.recent_buffer;
				ItemPointer indextid;
#if PG_VERSION_NUM >= 160000
				RelFileLocator rlocator = searchState->index->rd_locator;
#else
				RelFileNode rlocator = searchState->index->rd_node;
#endif

				/* Return buffer if immediately available */
				if (BufferIsValid(buf) && ReadRecentBuffer(rlocator, MAIN_FORKNUM, blkno, buf))
					return buf;

				/* Safety check */
				if (searchState->prefetchedLength >= searchState->prefetchedCapacity)
					elog(ERROR, "array full");

				/* Otherwise, add to prefetched list */
				indextid = &searchState->prefetched[searchState->prefetchedLength++];
				ItemPointerSet(indextid, blkno, *offno);

				/* Try another block if not at prefetch limit */
				if (searchState->prefetchedLength - searchState->prefetchedVisited < searchState->maxPrefetch)
					continue;
			}
			else
				searchState->prefetchDone = true;
		}

		/* Get next prefetched buffer */
		if (searchState->prefetchedVisited < searchState->prefetchedLength)
		{
			ItemPointer indextid = &searchState->prefetched[searchState->prefetchedVisited++];

			*offno = ItemPointerGetOffsetNumber(indextid);

			return ReadBuffer(searchState->index, ItemPointerGetBlockNumber(indextid));
		}

		/* Reset prefetch state */
		searchState->prefetchedLength = 0;
		searchState->prefetchedVisited = 0;
		searchState->prefetchDone = false;

		return InvalidBuffer;
	}
#else
	BlockNumber blkno = HnswSearchNextBlock(searchState, offno);

	if (!BlockNumberIsValid(blkno))
		return InvalidBuffer;

	return ReadBuffer(searchState->index, blkno);
#endif
}

/*
 * Algorithm 2 from paper
 */
List *
HnswSearchLayer(char *base, HnswQuery * q, List *ep, int ef, int lc, Relation index, HnswSupport * support, int m, bool inserting, HnswElement skipElement, visited_hash * v, pairingheap **discarded, bool initVisited, int64 *tuples, HnswSearchState * searchState)
{
	List	   *w = NIL;
	pairingheap *C = pairingheap_allocate(CompareNearestCandidates, NULL);
	pairingheap *W = pairingheap_allocate(CompareFurthestCandidates, NULL);
	int			wlen = 0;
	visited_hash vh;
	ListCell   *lc2;
	HnswNeighborArray *localNeighborhood = NULL;
	Size		neighborhoodSize = 0;
	int			lm = HnswGetLayerM(m, lc);
	bool		inMemory = index == NULL;

	searchState->unvisited = palloc_array_checked(HnswUnvisited, lm);
	searchState->unvisitedLength = 0;
	searchState->unvisitedCapacity = lm;

	if (v == NULL)
	{
		v = &vh;
		initVisited = true;
	}

	if (initVisited)
	{
		InitVisited(base, v, inMemory, ef, m);

		if (discarded != NULL)
			*discarded = pairingheap_allocate(CompareNearestDiscardedCandidates, NULL);
	}

	/* Create local memory for neighborhood if needed */
	if (inMemory)
	{
		neighborhoodSize = HNSW_NEIGHBOR_ARRAY_SIZE(lm);
		localNeighborhood = palloc(neighborhoodSize);
	}

	/* Add entry points to v, C, and W */
	foreach(lc2, ep)
	{
		HnswSearchCandidate *sc = (HnswSearchCandidate *) lfirst(lc2);
		bool		found;

		if (initVisited)
		{
			AddToVisited(base, v, sc->element, inMemory, &found);

			/* OK to count elements instead of tuples */
			if (tuples != NULL)
				(*tuples)++;
		}

		pairingheap_add(C, &sc->c_node);
		pairingheap_add(W, &sc->w_node);

		/*
		 * Do not count elements being deleted towards ef when vacuuming. It
		 * would be ideal to do this for inserts as well, but this could
		 * affect insert performance.
		 */
		if (CountElement(skipElement, HnswPtrAccess(base, sc->element)))
			wlen++;
	}

	while (!pairingheap_is_empty(C))
	{
		HnswSearchCandidate *c = HnswGetSearchCandidate(c_node, pairingheap_remove_first(C));
		HnswSearchCandidate *f = HnswGetSearchCandidate(w_node, pairingheap_first(W));
		HnswElement cElement;
#ifdef HNSW_SW_PREFETCH
		Buffer		curBuf = InvalidBuffer;
		Buffer		nextBuf = InvalidBuffer;
		OffsetNumber curOffno = InvalidOffsetNumber;
		OffsetNumber nextOffno = InvalidOffsetNumber;
#endif

		if (float8_gt(c->distance, f->distance))
			break;

		cElement = HnswPtrAccess(base, c->element);

		if (inMemory)
		{
			HnswLoadUnvisitedFromMemory(base, cElement, searchState->unvisited, &searchState->unvisitedLength, searchState->unvisitedCapacity, v, lc, localNeighborhood, neighborhoodSize);

#ifdef HNSW_SW_PREFETCH
			for (int i = 0; i < searchState->unvisitedLength; i++)
				HnswPrefetch(searchState->unvisited[i].element);
			for (int i = 0; i < Min(HNSW_PREFETCH_DISTANCE, searchState->unvisitedLength); i++)
				HnswPrefetchValue(base, searchState->unvisited[i].element);
#endif
		}
		else
			HnswLoadUnvisitedFromDisk(cElement, searchState->unvisited, &searchState->unvisitedLength, searchState->unvisitedCapacity, v, index, m, lm, lc, searchState);

		/* OK to count elements instead of tuples */
		if (tuples != NULL)
			(*tuples) += searchState->unvisitedLength;

		searchState->visited = 0;

#ifdef HNSW_SW_PREFETCH
		if (!inMemory)
		{
			curBuf = HnswSearchNextBuffer(searchState, &curOffno);
			nextBuf = BufferIsValid(curBuf) ? HnswSearchNextBuffer(searchState, &nextOffno) : InvalidBuffer;
			HnswPrefetchItemId(nextBuf, nextOffno);
		}
#endif

		for (;;)
		{
			HnswElement eElement;
			HnswSearchCandidate *e;
			double		eDistance;
			bool		alwaysAdd = wlen < ef;

			f = HnswGetSearchCandidate(w_node, pairingheap_first(W));

			if (inMemory)
			{
				if (searchState->visited >= searchState->unvisitedLength)
					break;

#ifdef HNSW_SW_PREFETCH
				if (searchState->visited + HNSW_PREFETCH_DISTANCE < searchState->unvisitedLength)
					HnswPrefetchValue(base, searchState->unvisited[searchState->visited + HNSW_PREFETCH_DISTANCE].element);
#endif

				eElement = searchState->unvisited[searchState->visited++].element;
				eDistance = GetElementDistance(base, eElement, q, support);
			}
			else
			{
				Buffer		buf;
				OffsetNumber offno;

#ifdef HNSW_SW_PREFETCH
				buf = curBuf;
				offno = curOffno;
				if (!BufferIsValid(buf))
					break;

				curBuf = nextBuf;
				curOffno = nextOffno;
				nextBuf = BufferIsValid(curBuf) ? HnswSearchNextBuffer(searchState, &nextOffno) : InvalidBuffer;
				HnswPrefetchItemId(nextBuf, nextOffno);
				HnswPrefetchTuple(curBuf, curOffno);
#else
				buf = HnswSearchNextBuffer(searchState, &offno);
				if (!BufferIsValid(buf))
					break;
#endif

				/* Avoid any allocations if not adding */
				eElement = NULL;
				HnswLoadElementImpl(buf, offno, &eDistance, q, index, support, inserting, alwaysAdd || discarded != NULL ? NULL : &f->distance, &eElement, skipElement != NULL, true);

				if (eElement == NULL)
					continue;
			}

			/* Make robust to issues */
			if (eElement->level < lc)
				continue;

			if (!(float8_lt(eDistance, f->distance) || alwaysAdd))
			{
				if (discarded != NULL)
				{
					/* Create a new candidate */
					e = HnswInitSearchCandidate(base, eElement, eDistance);
					pairingheap_add(*discarded, &e->w_node);
				}

				continue;
			}

			/* Create a new candidate */
			e = HnswInitSearchCandidate(base, eElement, eDistance);
			pairingheap_add(C, &e->c_node);
			pairingheap_add(W, &e->w_node);

			/*
			 * Do not count elements being deleted towards ef when vacuuming.
			 * It would be ideal to do this for inserts as well, but this
			 * could affect insert performance.
			 */
			if (CountElement(skipElement, eElement))
			{
				wlen++;

				/* No need to decrement wlen */
				if (wlen > ef)
				{
					HnswSearchCandidate *d = HnswGetSearchCandidate(w_node, pairingheap_remove_first(W));

					if (discarded != NULL)
						pairingheap_add(*discarded, &d->w_node);
				}
			}
		}
	}

	/* Add each element of W to w */
	while (!pairingheap_is_empty(W))
	{
		HnswSearchCandidate *sc = HnswGetSearchCandidate(w_node, pairingheap_remove_first(W));

		w = lappend(w, sc);
	}

	return w;
}

/*
 * Compare candidate distances with pointer tie-breaker
 */
static int
CompareCandidateDistances(const ListCell *a, const ListCell *b)
{
	HnswCandidate *hca = lfirst(a);
	HnswCandidate *hcb = lfirst(b);

	if (float4_lt(hca->distance, hcb->distance))
		return 1;

	if (float4_gt(hca->distance, hcb->distance))
		return -1;

	if ((uintptr_t) HnswPtrPointer(hca->element) < (uintptr_t) HnswPtrPointer(hcb->element))
		return 1;

	if ((uintptr_t) HnswPtrPointer(hca->element) > (uintptr_t) HnswPtrPointer(hcb->element))
		return -1;

	return 0;
}

/*
 * Compare candidate distances with offset tie-breaker
 */
static int
CompareCandidateDistancesOffset(const ListCell *a, const ListCell *b)
{
	HnswCandidate *hca = lfirst(a);
	HnswCandidate *hcb = lfirst(b);

	if (float4_lt(hca->distance, hcb->distance))
		return 1;

	if (float4_gt(hca->distance, hcb->distance))
		return -1;

	if (HnswPtrOffset(hca->element) < HnswPtrOffset(hcb->element))
		return 1;

	if (HnswPtrOffset(hca->element) > HnswPtrOffset(hcb->element))
		return -1;

	return 0;
}

/*
 * Check if an element is closer to q than any element from R
 */
static bool
CheckElementCloser(char *base, HnswCandidate * e, List *r, HnswSupport * support)
{
	HnswElement eElement = HnswPtrAccess(base, e->element);
	Datum		eValue = HnswGetValue(base, eElement);
	ListCell   *lc2;

	foreach(lc2, r)
	{
		HnswCandidate *ri = lfirst(lc2);
		HnswElement riElement = HnswPtrAccess(base, ri->element);
		Datum		riValue = HnswGetValue(base, riElement);
		float		distance = HnswGetDistance(eValue, riValue, support);

		if (float4_le(distance, e->distance))
			return false;
	}

	return true;
}

/*
 * Algorithm 4 from paper
 */
static List *
SelectNeighbors(char *base, List *c, int lm, HnswSupport * support, bool *closerSet, HnswCandidate * newCandidate, HnswCandidate * *pruned, bool sortCandidates)
{
	List	   *r = NIL;
	List	   *w = list_copy(c);
	HnswCandidate **wd;
	int			wdlen = 0;
	int			wdoff = 0;
	bool		mustCalculate = !(*closerSet);
	List	   *added = NIL;
	bool		removedAny = false;

	if (list_length(w) <= lm)
		return w;

	wd = palloc_array_checked(HnswCandidate *, list_length(w));

	/* Ensure order of candidates is deterministic for closer caching */
	if (sortCandidates)
	{
		if (base == NULL)
			list_sort(w, CompareCandidateDistances);
		else
			list_sort(w, CompareCandidateDistancesOffset);
	}

	while (list_length(w) > 0 && list_length(r) < lm)
	{
		/* Assumes w is already ordered desc */
		HnswCandidate *e = llast(w);

		w = list_delete_last(w);

		/* Use previous state of r and wd to skip work when possible */
		if (mustCalculate)
			e->closer = CheckElementCloser(base, e, r, support);
		else if (list_length(added) > 0)
		{
			/* Keep Valgrind happy for in-memory, parallel builds */
			if (base != NULL)
				VALGRIND_MAKE_MEM_DEFINED(&e->closer, 1);

			/*
			 * If the current candidate was closer, we only need to compare it
			 * with the other candidates that we have added.
			 */
			if (e->closer)
			{
				e->closer = CheckElementCloser(base, e, added, support);

				if (!e->closer)
					removedAny = true;
			}
			else
			{
				/*
				 * If we have removed any candidates from closer, a candidate
				 * that was not closer earlier might now be.
				 */
				if (removedAny)
				{
					e->closer = CheckElementCloser(base, e, r, support);
					if (e->closer)
						added = lappend(added, e);
				}
			}
		}
		else if (e == newCandidate)
		{
			e->closer = CheckElementCloser(base, e, r, support);
			if (e->closer)
				added = lappend(added, e);
		}

		/* Keep Valgrind happy for in-memory, parallel builds */
		if (base != NULL)
			VALGRIND_MAKE_MEM_DEFINED(&e->closer, 1);

		if (e->closer)
			r = lappend(r, e);
		else
			wd[wdlen++] = e;
	}

	/* Cached value can only be used in future if sorted deterministically */
	*closerSet = sortCandidates;

	/* Keep pruned connections */
	while (wdoff < wdlen && list_length(r) < lm)
		r = lappend(r, wd[wdoff++]);

	/* Return pruned for update connections */
	if (pruned != NULL)
	{
		if (wdoff < wdlen)
			*pruned = wd[wdoff];
		else
			*pruned = linitial(w);
	}

	return r;
}

/*
 * Add connections
 */
static void
AddConnections(char *base, HnswElement element, List *neighbors, int lc)
{
	ListCell   *lc2;
	HnswNeighborArray *a = HnswGetNeighbors(base, element, lc);

	foreach(lc2, neighbors)
		a->items[a->length++] = *((HnswCandidate *) lfirst(lc2));
}

/*
 * Update connections
 */
void
HnswUpdateConnection(char *base, HnswNeighborArray * neighbors, HnswElement newElement, float distance, int lm, int *updateIdx, Relation index, HnswSupport * support)
{
	HnswCandidate newHc;

	HnswPtrStore(base, newHc.element, newElement);
	newHc.distance = distance;

	if (neighbors->length < lm)
	{
		neighbors->items[neighbors->length++] = newHc;

		/* Track update */
		if (updateIdx != NULL)
			*updateIdx = -2;
	}
	else
	{
		/* Shrink connections */
		List	   *c = NIL;
		HnswCandidate *pruned = NULL;

		/* Add candidates */
		for (int i = 0; i < neighbors->length; i++)
			c = lappend(c, &neighbors->items[i]);
		c = lappend(c, &newHc);

		SelectNeighbors(base, c, lm, support, &neighbors->closerSet, &newHc, &pruned, true);

		/* Should not happen */
		if (pruned == NULL)
			return;

		/* Find and replace the pruned element */
		for (int i = 0; i < neighbors->length; i++)
		{
			if (HnswPtrEqual(base, neighbors->items[i].element, pruned->element))
			{
				neighbors->items[i] = newHc;

				/* Track update */
				if (updateIdx != NULL)
					*updateIdx = i;

				break;
			}
		}
	}
}

/*
 * Remove elements being deleted or skipped
 */
static List *
RemoveElements(char *base, List *w, HnswElement skipElement)
{
	ListCell   *lc2;
	List	   *w2 = NIL;

	/* Ensure does not access heaptidsLength during in-memory build */
	pg_memory_barrier();

	foreach(lc2, w)
	{
		HnswCandidate *hc = (HnswCandidate *) lfirst(lc2);
		HnswElement hce = HnswPtrAccess(base, hc->element);

		/* Skip self for vacuuming update */
		if (skipElement != NULL && hce->blkno == skipElement->blkno && hce->offno == skipElement->offno)
			continue;

		/* Skip elements being deleted */
		if (hce->heaptidsLength == 0)
			continue;

		/* Ensure vector is loaded */
		if (HnswPtrAccess(base, hce->value) == NULL)
			elog(ERROR, "vector not loaded");

		w2 = lappend(w2, hc);
	}

	return w2;
}

/*
 * Precompute hash
 */
static void
PrecomputeHash(char *base, HnswElement element)
{
	HnswElementPtr ptr;

	HnswPtrStore(base, ptr, element);

	if (base == NULL)
		element->hash = hash_pointer((uintptr_t) HnswPtrPointer(ptr));
	else
		element->hash = hash_offset(HnswPtrOffset(ptr));
}

/*
 * Algorithm 1 from paper
 */
void
HnswFindElementNeighbors(char *base, HnswElement element, HnswElement entryPoint, Relation index, HnswSupport * support, int m, int efConstruction, bool existing, bool maintenance)
{
	List	   *ep;
	List	   *w;
	int			level = element->level;
	int			entryLevel;
	HnswQuery	q;
	HnswElement skipElement = existing ? element : NULL;
	bool		inMemory = index == NULL;
	HnswSearchState searchState;

	HnswInitSearchState(&searchState, index, maintenance);

	q.value = HnswGetValue(base, element);

	/* Precompute hash */
	if (inMemory)
		PrecomputeHash(base, element);

	/* No neighbors if no entry point */
	if (entryPoint == NULL)
		return;

	/* Get entry point and level */
	ep = list_make1(HnswEntryCandidate(base, entryPoint, &q, index, support, true));
	entryLevel = entryPoint->level;

	/* 1st phase: greedy search to insert level */
	for (int lc = entryLevel; lc >= level + 1; lc--)
	{
		w = HnswSearchLayer(base, &q, ep, 1, lc, index, support, m, true, skipElement, NULL, NULL, true, NULL, &searchState);
		ep = w;
	}

	if (level > entryLevel)
		level = entryLevel;

	/* Add one for existing element */
	if (existing)
		efConstruction++;

	/* 2nd phase */
	for (int lc = level; lc >= 0; lc--)
	{
		int			lm = HnswGetLayerM(m, lc);
		List	   *neighbors;
		List	   *lw = NIL;
		ListCell   *lc2;

		w = HnswSearchLayer(base, &q, ep, efConstruction, lc, index, support, m, true, skipElement, NULL, NULL, true, NULL, &searchState);

		/* Convert search candidates to candidates */
		foreach(lc2, w)
		{
			HnswSearchCandidate *sc = lfirst(lc2);
			HnswCandidate *hc = palloc_object(HnswCandidate);

			hc->element = sc->element;
			hc->distance = sc->distance;

			lw = lappend(lw, hc);
		}

		/* Elements being deleted or skipped can help with search */
		/* but should be removed before selecting neighbors */
		if (!inMemory)
			lw = RemoveElements(base, lw, skipElement);

		/*
		 * Candidates are sorted, but not deterministically. Could set
		 * sortCandidates to true for in-memory builds to enable closer
		 * caching, but there does not seem to be a difference in performance.
		 */
		neighbors = SelectNeighbors(base, lw, lm, support, &HnswGetNeighbors(base, element, lc)->closerSet, NULL, NULL, false);

		AddConnections(base, element, neighbors, lc);

		ep = w;
	}

	HnswEndSearchState(&searchState);
}

/*
 * Record free space
 */
void
HnswRecordPageWithFreeSpace(Relation index, BlockNumber blkno, Page page, int m)
{
	Size		freeSpace = 0;
	OffsetNumber maxoffno = PageGetMaxOffsetNumber(page);

	for (OffsetNumber offno = FirstOffsetNumber; offno <= maxoffno; offno = OffsetNumberNext(offno))
	{
		ItemId		eitemid = PageGetItemId(page, offno);
		HnswElementTuple etup = (HnswElementTuple) PageGetItem(page, eitemid);
		Size		itemsize;

		/* Skip neighbor tuples */
		if (!HnswIsElementTuple(etup))
			continue;

		/* Skip live tuples */
		if (!etup->deleted)
			continue;

		/* Keep track of largest element tuple that will fit */
		itemsize = ItemIdGetLength(eitemid) + PageGetExactFreeSpace(page);

		freeSpace = Max(freeSpace, itemsize);
	}

	/*
	 * If no deleted element tuples, calculate largest element tuple that will
	 * fit along with neighbor tuple
	 */
	if (freeSpace == 0)
	{
		Size		pageSpace = PageGetFreeSpace(page);
		Size		ntupSpace = HNSW_NEIGHBOR_TUPLE_SIZE(0, m) + sizeof(ItemIdData);

		if (pageSpace > ntupSpace)
			freeSpace = pageSpace - ntupSpace;
	}

	RecordPageWithFreeSpace(index, blkno, freeSpace);
}

/*
 * Check dimensions match index
 */
void
HnswCheckDim(int expected, const HnswTypeInfo * typeInfo, Oid collation, Datum value)
{
	int32		dim = DatumGetInt32(DirectFunctionCall1Coll(typeInfo->dimensions, collation, value));

	if (dim != expected)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_EXCEPTION),
				 errmsg("expected %d dimensions, not %d", expected, dim)));
}

PGDLLEXPORT Datum vector_dims(PG_FUNCTION_ARGS);
PGDLLEXPORT Datum halfvec_vector_dims(PG_FUNCTION_ARGS);
PGDLLEXPORT Datum sparsevec_vector_dims(PG_FUNCTION_ARGS);

PGDLLEXPORT Datum l2_normalize(PG_FUNCTION_ARGS);
PGDLLEXPORT Datum halfvec_l2_normalize(PG_FUNCTION_ARGS);
PGDLLEXPORT Datum sparsevec_l2_normalize(PG_FUNCTION_ARGS);

static void
SparsevecCheckValue(Pointer v)
{
	SparseVector *vec = (SparseVector *) v;

	if (vec->nnz > HNSW_MAX_NNZ)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("sparsevec cannot have more than %d non-zero elements for hnsw index", HNSW_MAX_NNZ)));
}

/*
 * Get type info
 */
const		HnswTypeInfo *
HnswGetTypeInfo(Relation index)
{
	FmgrInfo   *procinfo = HnswOptionalProcInfo(index, HNSW_TYPE_INFO_PROC);

	if (procinfo == NULL)
	{
		static const HnswTypeInfo typeInfo = {
			.typeName = "vector",
			.maxDimensions = HNSW_MAX_DIM,
			.dimensions = vector_dims,
			.normalize = l2_normalize,
			.checkValue = NULL,
			.useFsm = false
		};

		return (&typeInfo);
	}
	else
		return (const HnswTypeInfo *) DatumGetPointer(FunctionCall0Coll(procinfo, InvalidOid));
}

FUNCTION_PREFIX PG_FUNCTION_INFO_V1(hnsw_halfvec_support);
Datum
hnsw_halfvec_support(PG_FUNCTION_ARGS)
{
	static const HnswTypeInfo typeInfo = {
		.typeName = "halfvec",
		.maxDimensions = HNSW_MAX_DIM * 2,
		.dimensions = halfvec_vector_dims,
		.normalize = halfvec_l2_normalize,
		.checkValue = NULL,
		.useFsm = false
	};

	PG_RETURN_POINTER(&typeInfo);
}

FUNCTION_PREFIX PG_FUNCTION_INFO_V1(hnsw_bit_support);
Datum
hnsw_bit_support(PG_FUNCTION_ARGS)
{
	static const HnswTypeInfo typeInfo = {
		.typeName = "bit",
		.maxDimensions = HNSW_MAX_DIM * 32,
		.dimensions = bitlength,
		.normalize = NULL,
		.checkValue = NULL,
		.useFsm = false
	};

	PG_RETURN_POINTER(&typeInfo);
}

FUNCTION_PREFIX PG_FUNCTION_INFO_V1(hnsw_sparsevec_support);
Datum
hnsw_sparsevec_support(PG_FUNCTION_ARGS)
{
	static const HnswTypeInfo typeInfo = {
		.typeName = "sparsevec",
		.maxDimensions = SPARSEVEC_MAX_DIM,
		.dimensions = sparsevec_vector_dims,
		.normalize = sparsevec_l2_normalize,
		.checkValue = SparsevecCheckValue,
		.useFsm = true
	};

	PG_RETURN_POINTER(&typeInfo);
}
