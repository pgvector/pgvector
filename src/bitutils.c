#include "postgres.h"

#include "bitutils.h"
#include "halfvec.h"			/* for USE_DISPATCH and USE_TARGET_CLONES */
#include "port/pg_bitutils.h"

#if defined(USE_DISPATCH) && (defined(__x86_64__) || defined(_M_AMD64))
#include <immintrin.h>

#if defined(USE__GET_CPUID)
#include <cpuid.h>
#else
#include <intrin.h>
#endif

#define BIT_AVX512_DISPATCH
#endif

#if defined(USE_DISPATCH) && defined(USE_SVE) && (defined(USE_GETAUXVAL) || defined(USE_ELF_AUX_INFO))
#include <arm_sve.h>
#include <sys/auxv.h>

#if defined(AT_HWCAP) && defined(HWCAP_SVE)
#define BIT_SVE_DISPATCH
#endif
#endif

/* Disable for LLVM due to crash with bitcode generation */
#if defined(USE_TARGET_CLONES) && defined(__x86_64__) && !defined(__llvm__)
#if defined(USE_ARCH_TARGETS)
#define BIT_TARGET_CLONES __attribute__((target_clones("default", "arch=x86-64-v2")))
#else
#define BIT_TARGET_CLONES __attribute__((target_clones("default", "popcnt")))
#endif
#else
#define BIT_TARGET_CLONES
#endif

/* Use built-ins when possible for Postgres < 19 for inlining */
#if PG_VERSION_NUM >= 190000
#define popcount64(x) pg_popcount64(x)
#elif defined(HAVE__BUILTIN_POPCOUNT) && (defined(HAVE_LONG_INT_64) || SIZEOF_LONG == 8)
#define popcount64(x) __builtin_popcountl(x)
#elif defined(HAVE__BUILTIN_POPCOUNT) && (defined(HAVE_LONG_LONG_INT_64) || SIZEOF_LONG_LONG == 8)
#define popcount64(x) __builtin_popcountll(x)
#elif !defined(_MSC_VER)
/* Fails to resolve with MSVC */
#define popcount64(x) pg_popcount64(x)
#endif

uint64		(*BitHammingDistance) (uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 distance);
double		(*BitJaccardDistance) (uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 num, uint64 denom);

BIT_TARGET_CLONES static uint64
BitHammingDistanceDefault(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 distance)
{
#ifdef popcount64
	for (; bytes >= sizeof(uint64); bytes -= sizeof(uint64))
	{
		uint64		axs;
		uint64		bxs;

		/* Ensure aligned */
		memcpy(&axs, ax, sizeof(uint64));
		memcpy(&bxs, bx, sizeof(uint64));

		distance += popcount64(axs ^ bxs);

		ax += sizeof(uint64);
		bx += sizeof(uint64);
	}
#endif

	for (uint32 i = 0; i < bytes; i++)
		distance += pg_number_of_ones[ax[i] ^ bx[i]];

	return distance;
}

BIT_TARGET_CLONES static double
BitJaccardDistanceDefault(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 num, uint64 denom)
{
#ifdef popcount64
	for (; bytes >= sizeof(uint64); bytes -= sizeof(uint64))
	{
		uint64		axs;
		uint64		bxs;

		/* Ensure aligned */
		memcpy(&axs, ax, sizeof(uint64));
		memcpy(&bxs, bx, sizeof(uint64));

		num += popcount64(axs & bxs);
		denom += popcount64(axs | bxs);

		ax += sizeof(uint64);
		bx += sizeof(uint64);
	}
#endif

	for (uint32 i = 0; i < bytes; i++)
	{
		num += pg_number_of_ones[ax[i] & bx[i]];
		denom += pg_number_of_ones[ax[i] | bx[i]];
	}

	if (denom == 0)
		return 1;
	else
		return 1 - (num / (double) denom);
}

#ifdef BIT_AVX512_DISPATCH
#ifdef _MSC_VER
#define TARGET_AVX512_POPCOUNT
#else
#define TARGET_AVX512_POPCOUNT __attribute__((target("avx512f,avx512vpopcntdq")))
#endif

TARGET_AVX512_POPCOUNT static uint64
BitHammingDistanceAvx512Popcount(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 distance)
{
	__m512i		dist = _mm512_setzero_si512();

	for (; bytes >= sizeof(__m512i); bytes -= sizeof(__m512i))
	{
		__m512i		axs = _mm512_loadu_si512((const __m512i *) ax);
		__m512i		bxs = _mm512_loadu_si512((const __m512i *) bx);

		dist = _mm512_add_epi64(dist, _mm512_popcnt_epi64(_mm512_xor_si512(axs, bxs)));

		ax += sizeof(__m512i);
		bx += sizeof(__m512i);
	}

	distance += _mm512_reduce_add_epi64(dist);

	return BitHammingDistanceDefault(bytes, ax, bx, distance);
}

TARGET_AVX512_POPCOUNT static double
BitJaccardDistanceAvx512Popcount(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 num, uint64 denom)
{
	__m512i		numx = _mm512_setzero_si512();
	__m512i		denomx = _mm512_setzero_si512();

	for (; bytes >= sizeof(__m512i); bytes -= sizeof(__m512i))
	{
		__m512i		axs = _mm512_loadu_si512((const __m512i *) ax);
		__m512i		bxs = _mm512_loadu_si512((const __m512i *) bx);

		numx = _mm512_add_epi64(numx, _mm512_popcnt_epi64(_mm512_and_si512(axs, bxs)));
		denomx = _mm512_add_epi64(denomx, _mm512_popcnt_epi64(_mm512_or_si512(axs, bxs)));

		ax += sizeof(__m512i);
		bx += sizeof(__m512i);
	}

	num += _mm512_reduce_add_epi64(numx);
	denom += _mm512_reduce_add_epi64(denomx);

	return BitJaccardDistanceDefault(bytes, ax, bx, num, denom);
}

#define CPU_FEATURE_OSXSAVE         (1 << 27)	/* F1 ECX */
#define CPU_FEATURE_AVX512F         (1 << 16)	/* F7,0 EBX */
#define CPU_FEATURE_AVX512VPOPCNTDQ (1 << 14)	/* F7,0 ECX */

#ifdef _MSC_VER
#define TARGET_XSAVE
#else
#define TARGET_XSAVE __attribute__((target("xsave")))
#endif

TARGET_XSAVE static bool
SupportsAvx512Popcount(void)
{
	unsigned int exx[4] = {0, 0, 0, 0};

#if defined(USE__GET_CPUID)
	__get_cpuid(1, &exx[0], &exx[1], &exx[2], &exx[3]);
#else
	__cpuid(exx, 1);
#endif

	/* Check OS supports XSAVE */
	if ((exx[2] & CPU_FEATURE_OSXSAVE) != CPU_FEATURE_OSXSAVE)
		return false;

	/* Check XMM, YMM, and ZMM registers are enabled */
	if ((_xgetbv(0) & 0xe6) != 0xe6)
		return false;

#if defined(USE__GET_CPUID)
	__get_cpuid_count(7, 0, &exx[0], &exx[1], &exx[2], &exx[3]);
#else
	__cpuidex(exx, 7, 0);
#endif

	/* Check AVX512F */
	if ((exx[1] & CPU_FEATURE_AVX512F) != CPU_FEATURE_AVX512F)
		return false;

	/* Check AVX512VPOPCNTDQ */
	return (exx[2] & CPU_FEATURE_AVX512VPOPCNTDQ) == CPU_FEATURE_AVX512VPOPCNTDQ;
}
#endif

#if defined(BIT_SVE_DISPATCH)
#define TARGET_SVE __attribute__((target("+sve")))

TARGET_SVE static uint64
BitHammingDistanceSve(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 distance)
{
	uint32		width = svcntb();
	svbool_t	pt64 = svptrue_b64();
	svuint64_t	dist = svdup_n_u64(0);

	for (; bytes >= width; bytes -= width)
	{
		svuint64_t	axs = svld1_u64(pt64, (const uint64_t *) ax);
		svuint64_t	bxs = svld1_u64(pt64, (const uint64_t *) bx);

		dist = svadd_u64_x(pt64, dist, svcnt_u64_x(pt64, sveor_u64_x(pt64, axs, bxs)));

		ax += width;
		bx += width;
	}

	distance += svaddv_u64(pt64, dist);

	return BitHammingDistanceDefault(bytes, ax, bx, distance);
}

TARGET_SVE static double
BitJaccardDistanceSve(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 num, uint64 denom)
{
	uint32		width = svcntb();
	svbool_t	pt64 = svptrue_b64();
	svuint64_t	numx = svdup_n_u64(0);
	svuint64_t	denomx = svdup_n_u64(0);

	for (; bytes >= width; bytes -= width)
	{
		svuint64_t	axs = svld1_u64(pt64, (const uint64_t *) ax);
		svuint64_t	bxs = svld1_u64(pt64, (const uint64_t *) bx);

		numx = svadd_u64_x(pt64, abx, svcnt_u64_x(pt64, svand_u64_x(pt64, axs, bxs)));
		denomx = svadd_u64_x(pt64, aax, svcnt_u64_x(pt64, svorr_u64_x(pt64, axs, bxs)));

		ax += width;
		bx += width;
	}

	num += svaddv_u64(pt64, numx);
	denom += svaddv_u64(pt64, denomx);

	return BitJaccardDistanceDefault(bytes, ax, bx, num, denom);
}

static bool
SupportsSve(void)
{
#if defined(USE_GETAUXVAL)
	return (getauxval(AT_HWCAP) & HWCAP_SVE) != 0;
#else
	unsigned long hwcap;

	if (elf_aux_info(AT_HWCAP, &hwcap, sizeof(hwcap)) != 0)
		return false;

	return (hwcap & HWCAP_SVE) != 0;
#endif
}
#endif

void
BitvecInit(void)
{
	/*
	 * Could skip pointer when single function, but no difference in
	 * performance
	 */
	BitHammingDistance = BitHammingDistanceDefault;
	BitJaccardDistance = BitJaccardDistanceDefault;

#ifdef BIT_AVX512_DISPATCH
	if (SupportsAvx512Popcount())
	{
		BitHammingDistance = BitHammingDistanceAvx512Popcount;
		BitJaccardDistance = BitJaccardDistanceAvx512Popcount;
	}
#endif

#if defined(BIT_SVE_DISPATCH)
	if (SupportsSve())
	{
		BitHammingDistance = BitHammingDistanceSve;
		BitJaccardDistance = BitJaccardDistanceSve;
	}
#endif
}
