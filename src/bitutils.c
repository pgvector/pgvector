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

#define BIT_X86_DISPATCH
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
double		(*BitJaccardDistance) (uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 ab, uint64 aorb);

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
BitJaccardDistanceDefault(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 ab, uint64 aorb)
{
#ifdef popcount64
	for (; bytes >= sizeof(uint64); bytes -= sizeof(uint64))
	{
		uint64		axs;
		uint64		bxs;

		/* Ensure aligned */
		memcpy(&axs, ax, sizeof(uint64));
		memcpy(&bxs, bx, sizeof(uint64));

		ab += popcount64(axs & bxs);
		aorb += popcount64(axs | bxs);

		ax += sizeof(uint64);
		bx += sizeof(uint64);
	}
#endif

	for (uint32 i = 0; i < bytes; i++)
	{
		ab += pg_number_of_ones[ax[i] & bx[i]];
		aorb += pg_number_of_ones[ax[i] | bx[i]];
	}

	if (ab == 0)
		return 1;
	else
		return 1 - (ab / ((double) aorb));
}

#ifdef BIT_X86_DISPATCH
#ifdef _MSC_VER
#define TARGET_AVX512_POPCOUNT
#define TARGET_AVX2
#else
#define TARGET_AVX512_POPCOUNT __attribute__((target("avx512f,avx512vpopcntdq")))
#define TARGET_AVX2 __attribute__((target("avx2")))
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
BitJaccardDistanceAvx512Popcount(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 ab, uint64 aorb)
{
	__m512i		abx = _mm512_setzero_si512();
	__m512i		aorbx = _mm512_setzero_si512();

	for (; bytes >= sizeof(__m512i); bytes -= sizeof(__m512i))
	{
		__m512i		axs = _mm512_loadu_si512((const __m512i *) ax);
		__m512i		bxs = _mm512_loadu_si512((const __m512i *) bx);

		abx = _mm512_add_epi64(abx, _mm512_popcnt_epi64(_mm512_and_si512(axs, bxs)));
		aorbx = _mm512_add_epi64(aorbx, _mm512_popcnt_epi64(_mm512_or_si512(axs, bxs)));

		ax += sizeof(__m512i);
		bx += sizeof(__m512i);
	}

	ab += _mm512_reduce_add_epi64(abx);
	aorb += _mm512_reduce_add_epi64(aorbx);

	return BitJaccardDistanceDefault(bytes, ax, bx, ab, aorb);
}

TARGET_AVX2 static inline __m256i
Popcount256(__m256i v, __m256i lookup, __m256i low_mask)
{
	__m256i		lo = _mm256_and_si256(v, low_mask);
	__m256i		hi = _mm256_and_si256(_mm256_srli_epi16(v, 4), low_mask);

	return _mm256_add_epi8(_mm256_shuffle_epi8(lookup, lo), _mm256_shuffle_epi8(lookup, hi));
}

TARGET_AVX2 static inline uint64
Hsum256Epi64(__m256i v)
{
	__m128i		lo = _mm256_castsi256_si128(v);
	__m128i		hi = _mm256_extracti128_si256(v, 1);
	__m128i		s = _mm_add_epi64(lo, hi);
	__m128i		s2 = _mm_add_epi64(s, _mm_unpackhi_epi64(s, s));

	return (uint64) _mm_cvtsi128_si64(s2);
}

TARGET_AVX2 static inline void
Csa256(__m256i *h, __m256i *l, __m256i a, __m256i b, __m256i c)
{
	__m256i		u = _mm256_xor_si256(a, b);

	*h = _mm256_or_si256(_mm256_and_si256(a, b), _mm256_and_si256(u, c));
	*l = _mm256_xor_si256(u, c);
}

TARGET_AVX2 static uint64
BitHammingDistanceAvx2(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 distance)
{
	if (bytes < 128)
		return BitHammingDistanceDefault(bytes, ax, bx, distance);

	{
		const __m256i lookup = _mm256_setr_epi8(
												0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4,
												0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4);
		const __m256i low_mask = _mm256_set1_epi8(0x0f);
		const __m256i zero = _mm256_setzero_si256();
		__m256i		total = zero;

		if (bytes >= 512)
		{
			__m256i		ones = zero;
			__m256i		twos = zero;
			__m256i		fours = zero;
			__m256i		eights = zero;
			__m256i		twosA;
			__m256i		twosB;
			__m256i		foursA;
			__m256i		foursB;
			__m256i		acc8 = zero;
			uint32		inner = 0;

			for (; bytes >= 256; bytes -= 256)
			{
				__m256i		v0 = _mm256_xor_si256(_mm256_loadu_si256((const __m256i *) (ax + 0)), _mm256_loadu_si256((const __m256i *) (bx + 0)));
				__m256i		v1 = _mm256_xor_si256(_mm256_loadu_si256((const __m256i *) (ax + 32)), _mm256_loadu_si256((const __m256i *) (bx + 32)));
				__m256i		v2 = _mm256_xor_si256(_mm256_loadu_si256((const __m256i *) (ax + 64)), _mm256_loadu_si256((const __m256i *) (bx + 64)));
				__m256i		v3 = _mm256_xor_si256(_mm256_loadu_si256((const __m256i *) (ax + 96)), _mm256_loadu_si256((const __m256i *) (bx + 96)));
				__m256i		v4 = _mm256_xor_si256(_mm256_loadu_si256((const __m256i *) (ax + 128)), _mm256_loadu_si256((const __m256i *) (bx + 128)));
				__m256i		v5 = _mm256_xor_si256(_mm256_loadu_si256((const __m256i *) (ax + 160)), _mm256_loadu_si256((const __m256i *) (bx + 160)));
				__m256i		v6 = _mm256_xor_si256(_mm256_loadu_si256((const __m256i *) (ax + 192)), _mm256_loadu_si256((const __m256i *) (bx + 192)));
				__m256i		v7 = _mm256_xor_si256(_mm256_loadu_si256((const __m256i *) (ax + 224)), _mm256_loadu_si256((const __m256i *) (bx + 224)));

				Csa256(&twosA, &ones, ones, v0, v1);
				Csa256(&twosB, &ones, ones, v2, v3);
				Csa256(&foursA, &twos, twos, twosA, twosB);
				Csa256(&twosA, &ones, ones, v4, v5);
				Csa256(&twosB, &ones, ones, v6, v7);
				Csa256(&foursB, &twos, twos, twosA, twosB);
				Csa256(&eights, &fours, fours, foursA, foursB);

				acc8 = _mm256_add_epi8(acc8, Popcount256(eights, lookup, low_mask));
				if (++inner == 31)
				{
					total = _mm256_add_epi64(total, _mm256_sad_epu8(acc8, zero));
					acc8 = zero;
					inner = 0;
				}

				ax += 256;
				bx += 256;
			}

			total = _mm256_add_epi64(total, _mm256_sad_epu8(acc8, zero));
			total = _mm256_slli_epi64(total, 3);
			total = _mm256_add_epi64(total, _mm256_slli_epi64(_mm256_sad_epu8(Popcount256(fours, lookup, low_mask), zero), 2));
			total = _mm256_add_epi64(total, _mm256_slli_epi64(_mm256_sad_epu8(Popcount256(twos, lookup, low_mask), zero), 1));
			total = _mm256_add_epi64(total, _mm256_sad_epu8(Popcount256(ones, lookup, low_mask), zero));
		}

		if (bytes >= 32)
		{
			/* Guaranteed < 512 bytes here, so at most 15 iterations (15 * 8 <= 255) */
			__m256i		acc = zero;

			for (; bytes >= 32; bytes -= 32)
			{
				__m256i		axs = _mm256_loadu_si256((const __m256i *) ax);
				__m256i		bxs = _mm256_loadu_si256((const __m256i *) bx);

				acc = _mm256_add_epi8(acc, Popcount256(_mm256_xor_si256(axs, bxs), lookup, low_mask));

				ax += 32;
				bx += 32;
			}

			total = _mm256_add_epi64(total, _mm256_sad_epu8(acc, zero));
		}

		distance += Hsum256Epi64(total);

		return BitHammingDistanceDefault(bytes, ax, bx, distance);
	}
}

TARGET_AVX2 static double
BitJaccardDistanceAvx2(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 ab, uint64 aorb)
{
	if (bytes < 128)
		return BitJaccardDistanceDefault(bytes, ax, bx, ab, aorb);

	{
		const __m256i lookup = _mm256_setr_epi8(
												0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4,
												0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4);
		const __m256i low_mask = _mm256_set1_epi8(0x0f);
		const __m256i zero = _mm256_setzero_si256();
		__m256i		total_ab = zero;
		__m256i		total_or = zero;

		if (bytes >= 512)
		{
			__m256i		ab_ones = zero;
			__m256i		ab_twos = zero;
			__m256i		ab_fours = zero;
			__m256i		or_ones = zero;
			__m256i		or_twos = zero;
			__m256i		or_fours = zero;
			__m256i		acc4_ab = zero;
			__m256i		acc4_or = zero;
			uint32		inner = 0;

			for (; bytes >= 128; bytes -= 128)
			{
				__m256i		a0 = _mm256_loadu_si256((const __m256i *) (ax + 0));
				__m256i		b0 = _mm256_loadu_si256((const __m256i *) (bx + 0));
				__m256i		a1 = _mm256_loadu_si256((const __m256i *) (ax + 32));
				__m256i		b1 = _mm256_loadu_si256((const __m256i *) (bx + 32));
				__m256i		a2 = _mm256_loadu_si256((const __m256i *) (ax + 64));
				__m256i		b2 = _mm256_loadu_si256((const __m256i *) (bx + 64));
				__m256i		a3 = _mm256_loadu_si256((const __m256i *) (ax + 96));
				__m256i		b3 = _mm256_loadu_si256((const __m256i *) (bx + 96));
				__m256i		ab_twosA;
				__m256i		ab_twosB;
				__m256i		or_twosA;
				__m256i		or_twosB;

				Csa256(&ab_twosA, &ab_ones, ab_ones, _mm256_and_si256(a0, b0), _mm256_and_si256(a1, b1));
				Csa256(&or_twosA, &or_ones, or_ones, _mm256_or_si256(a0, b0), _mm256_or_si256(a1, b1));
				Csa256(&ab_twosB, &ab_ones, ab_ones, _mm256_and_si256(a2, b2), _mm256_and_si256(a3, b3));
				Csa256(&or_twosB, &or_ones, or_ones, _mm256_or_si256(a2, b2), _mm256_or_si256(a3, b3));
				Csa256(&ab_fours, &ab_twos, ab_twos, ab_twosA, ab_twosB);
				Csa256(&or_fours, &or_twos, or_twos, or_twosA, or_twosB);

				acc4_ab = _mm256_add_epi8(acc4_ab, Popcount256(ab_fours, lookup, low_mask));
				acc4_or = _mm256_add_epi8(acc4_or, Popcount256(or_fours, lookup, low_mask));
				if (++inner == 31)
				{
					total_ab = _mm256_add_epi64(total_ab, _mm256_sad_epu8(acc4_ab, zero));
					total_or = _mm256_add_epi64(total_or, _mm256_sad_epu8(acc4_or, zero));
					acc4_ab = zero;
					acc4_or = zero;
					inner = 0;
				}

				ax += 128;
				bx += 128;
			}

			total_ab = _mm256_add_epi64(total_ab, _mm256_sad_epu8(acc4_ab, zero));
			total_or = _mm256_add_epi64(total_or, _mm256_sad_epu8(acc4_or, zero));
			total_ab = _mm256_slli_epi64(total_ab, 2);
			total_or = _mm256_slli_epi64(total_or, 2);
			total_ab = _mm256_add_epi64(total_ab, _mm256_slli_epi64(_mm256_sad_epu8(Popcount256(ab_twos, lookup, low_mask), zero), 1));
			total_or = _mm256_add_epi64(total_or, _mm256_slli_epi64(_mm256_sad_epu8(Popcount256(or_twos, lookup, low_mask), zero), 1));
			total_ab = _mm256_add_epi64(total_ab, _mm256_sad_epu8(Popcount256(ab_ones, lookup, low_mask), zero));
			total_or = _mm256_add_epi64(total_or, _mm256_sad_epu8(Popcount256(or_ones, lookup, low_mask), zero));
		}

		if (bytes >= 32)
		{
			/* Guaranteed < 512 bytes here, so at most 15 iterations (15 * 8 <= 255) */
			__m256i		acc_ab = zero;
			__m256i		acc_or = zero;

			for (; bytes >= 32; bytes -= 32)
			{
				__m256i		axs = _mm256_loadu_si256((const __m256i *) ax);
				__m256i		bxs = _mm256_loadu_si256((const __m256i *) bx);

				acc_ab = _mm256_add_epi8(acc_ab, Popcount256(_mm256_and_si256(axs, bxs), lookup, low_mask));
				acc_or = _mm256_add_epi8(acc_or, Popcount256(_mm256_or_si256(axs, bxs), lookup, low_mask));

				ax += 32;
				bx += 32;
			}

			total_ab = _mm256_add_epi64(total_ab, _mm256_sad_epu8(acc_ab, zero));
			total_or = _mm256_add_epi64(total_or, _mm256_sad_epu8(acc_or, zero));
		}

		ab += Hsum256Epi64(total_ab);
		aorb += Hsum256Epi64(total_or);

		return BitJaccardDistanceDefault(bytes, ax, bx, ab, aorb);
	}
}

#define CPU_FEATURE_OSXSAVE         (1 << 27)	/* F1 ECX */
#define CPU_FEATURE_AVX2            (1 << 5)	/* F7,0 EBX */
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

TARGET_XSAVE static bool
SupportsAvx2(void)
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

	/* Check XMM and YMM registers are enabled */
	if ((_xgetbv(0) & 6) != 6)
		return false;

#if defined(USE__GET_CPUID)
	__get_cpuid_count(7, 0, &exx[0], &exx[1], &exx[2], &exx[3]);
#else
	__cpuidex(exx, 7, 0);
#endif

	/* Check AVX2 */
	return (exx[1] & CPU_FEATURE_AVX2) == CPU_FEATURE_AVX2;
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
BitJaccardDistanceSve(uint32 bytes, unsigned char *ax, unsigned char *bx, uint64 ab, uint64 aorb)
{
	uint32		width = svcntb();
	svbool_t	pt64 = svptrue_b64();
	svuint64_t	abx = svdup_n_u64(0);
	svuint64_t	aorbx = svdup_n_u64(0);

	for (; bytes >= width; bytes -= width)
	{
		svuint64_t	axs = svld1_u64(pt64, (const uint64_t *) ax);
		svuint64_t	bxs = svld1_u64(pt64, (const uint64_t *) bx);

		abx = svadd_u64_x(pt64, abx, svcnt_u64_x(pt64, svand_u64_x(pt64, axs, bxs)));
		aorbx = svadd_u64_x(pt64, aorbx, svcnt_u64_x(pt64, svorr_u64_x(pt64, axs, bxs)));

		ax += width;
		bx += width;
	}

	ab += svaddv_u64(pt64, abx);
	aorb += svaddv_u64(pt64, aorbx);

	return BitJaccardDistanceDefault(bytes, ax, bx, ab, aorb);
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

#ifdef BIT_X86_DISPATCH
	if (SupportsAvx512Popcount())
	{
		BitHammingDistance = BitHammingDistanceAvx512Popcount;
		BitJaccardDistance = BitJaccardDistanceAvx512Popcount;
	}
	else if (SupportsAvx2())
	{
		BitHammingDistance = BitHammingDistanceAvx2;
		BitJaccardDistance = BitJaccardDistanceAvx2;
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
