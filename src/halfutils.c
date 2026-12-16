#include "postgres.h"

#include <math.h>

#include "halfutils.h"
#include "halfvec.h"

#ifdef HALFVEC_DISPATCH
#include <immintrin.h>

#if defined(USE__GET_CPUID)
#include <cpuid.h>
#else
#include <intrin.h>
#endif
#elif defined(USE_DISPATCH) && defined(USE_NEON) && (defined(USE_GETAUXVAL) || defined(USE_ELF_AUX_INFO) || defined(__APPLE__))
#include <arm_neon.h>

#if defined(__APPLE__)
#include <sys/sysctl.h>

#define HALFVEC_FHM_DISPATCH
#else
#include <sys/auxv.h>

#if defined(AT_HWCAP) && defined(HWCAP_ASIMDFHM)
#define HALFVEC_FHM_DISPATCH
#endif
#endif
#endif

float		(*HalfvecL2SquaredDistance) (int dim, half * ax, half * bx);
float		(*HalfvecInnerProduct) (int dim, half * ax, half * bx);
double		(*HalfvecCosineSimilarity) (int dim, half * ax, half * bx);
float		(*HalfvecL1Distance) (int dim, half * ax, half * bx);

static float
HalfvecL2SquaredDistanceDefault(int dim, half * ax, half * bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
	{
		float		diff = HalfToFloat4(ax[i]) - HalfToFloat4(bx[i]);

		distance += diff * diff;
	}

	return distance;
}

static float
HalfvecInnerProductDefault(int dim, half * ax, half * bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += HalfToFloat4(ax[i]) * HalfToFloat4(bx[i]);

	return distance;
}

static double
HalfvecCosineSimilarityDefault(int dim, half * ax, half * bx)
{
	float		similarity = 0.0;
	float		norma = 0.0;
	float		normb = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
	{
		float		axi = HalfToFloat4(ax[i]);
		float		bxi = HalfToFloat4(bx[i]);

		similarity += axi * bxi;
		norma += axi * axi;
		normb += bxi * bxi;
	}

	/* Use sqrt(a * b) over sqrt(a) * sqrt(b) */
	return (double) similarity / sqrt((double) norma * (double) normb);
}

static float
HalfvecL1DistanceDefault(int dim, half * ax, half * bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += fabsf(HalfToFloat4(ax[i]) - HalfToFloat4(bx[i]));

	return distance;
}

#ifdef HALFVEC_DISPATCH
#ifdef _MSC_VER
#define TARGET_F16C
#else
#define TARGET_F16C __attribute__((target("avx,f16c,fma")))
#endif

TARGET_F16C static float
HalfvecL2SquaredDistanceF16c(int dim, half * ax, half * bx)
{
	float		distance;
	int			i;
	float		s[8];
	int			count = (dim / 32) * 32;
	int			count8 = (dim / 8) * 8;
	__m256		dist0 = _mm256_setzero_ps();
	__m256		dist1 = _mm256_setzero_ps();
	__m256		dist2 = _mm256_setzero_ps();
	__m256		dist3 = _mm256_setzero_ps();

	for (i = 0; i < count; i += 32)
	{
		__m128i		axi0 = _mm_loadu_si128((__m128i *) (ax + i));
		__m128i		axi1 = _mm_loadu_si128((__m128i *) (ax + i + 8));
		__m128i		axi2 = _mm_loadu_si128((__m128i *) (ax + i + 16));
		__m128i		axi3 = _mm_loadu_si128((__m128i *) (ax + i + 24));
		__m128i		bxi0 = _mm_loadu_si128((__m128i *) (bx + i));
		__m128i		bxi1 = _mm_loadu_si128((__m128i *) (bx + i + 8));
		__m128i		bxi2 = _mm_loadu_si128((__m128i *) (bx + i + 16));
		__m128i		bxi3 = _mm_loadu_si128((__m128i *) (bx + i + 24));

		__m256		diff0 = _mm256_sub_ps(_mm256_cvtph_ps(axi0), _mm256_cvtph_ps(bxi0));
		__m256		diff1 = _mm256_sub_ps(_mm256_cvtph_ps(axi1), _mm256_cvtph_ps(bxi1));
		__m256		diff2 = _mm256_sub_ps(_mm256_cvtph_ps(axi2), _mm256_cvtph_ps(bxi2));
		__m256		diff3 = _mm256_sub_ps(_mm256_cvtph_ps(axi3), _mm256_cvtph_ps(bxi3));

		dist0 = _mm256_fmadd_ps(diff0, diff0, dist0);
		dist1 = _mm256_fmadd_ps(diff1, diff1, dist1);
		dist2 = _mm256_fmadd_ps(diff2, diff2, dist2);
		dist3 = _mm256_fmadd_ps(diff3, diff3, dist3);
	}

	for (; i < count8; i += 8)
	{
		__m128i		axi0 = _mm_loadu_si128((__m128i *) (ax + i));
		__m128i		bxi0 = _mm_loadu_si128((__m128i *) (bx + i));

		__m256		diff0 = _mm256_sub_ps(_mm256_cvtph_ps(axi0), _mm256_cvtph_ps(bxi0));

		dist0 = _mm256_fmadd_ps(diff0, diff0, dist0);
	}

	_mm256_storeu_ps(s, _mm256_add_ps(_mm256_add_ps(dist0, dist1), _mm256_add_ps(dist2, dist3)));

	distance = s[0] + s[1] + s[2] + s[3] + s[4] + s[5] + s[6] + s[7];

	for (; i < dim; i++)
	{
		float		diff = HalfToFloat4(ax[i]) - HalfToFloat4(bx[i]);

		distance += diff * diff;
	}

	return distance;
}

TARGET_F16C static float
HalfvecInnerProductF16c(int dim, half * ax, half * bx)
{
	float		distance;
	int			i;
	float		s[8];
	int			count = (dim / 32) * 32;
	int			count8 = (dim / 8) * 8;
	__m256		dist0 = _mm256_setzero_ps();
	__m256		dist1 = _mm256_setzero_ps();
	__m256		dist2 = _mm256_setzero_ps();
	__m256		dist3 = _mm256_setzero_ps();

	for (i = 0; i < count; i += 32)
	{
		__m128i		axi0 = _mm_loadu_si128((__m128i *) (ax + i));
		__m128i		axi1 = _mm_loadu_si128((__m128i *) (ax + i + 8));
		__m128i		axi2 = _mm_loadu_si128((__m128i *) (ax + i + 16));
		__m128i		axi3 = _mm_loadu_si128((__m128i *) (ax + i + 24));
		__m128i		bxi0 = _mm_loadu_si128((__m128i *) (bx + i));
		__m128i		bxi1 = _mm_loadu_si128((__m128i *) (bx + i + 8));
		__m128i		bxi2 = _mm_loadu_si128((__m128i *) (bx + i + 16));
		__m128i		bxi3 = _mm_loadu_si128((__m128i *) (bx + i + 24));

		dist0 = _mm256_fmadd_ps(_mm256_cvtph_ps(axi0), _mm256_cvtph_ps(bxi0), dist0);
		dist1 = _mm256_fmadd_ps(_mm256_cvtph_ps(axi1), _mm256_cvtph_ps(bxi1), dist1);
		dist2 = _mm256_fmadd_ps(_mm256_cvtph_ps(axi2), _mm256_cvtph_ps(bxi2), dist2);
		dist3 = _mm256_fmadd_ps(_mm256_cvtph_ps(axi3), _mm256_cvtph_ps(bxi3), dist3);
	}

	for (; i < count8; i += 8)
	{
		__m128i		axi0 = _mm_loadu_si128((__m128i *) (ax + i));
		__m128i		bxi0 = _mm_loadu_si128((__m128i *) (bx + i));

		dist0 = _mm256_fmadd_ps(_mm256_cvtph_ps(axi0), _mm256_cvtph_ps(bxi0), dist0);
	}

	_mm256_storeu_ps(s, _mm256_add_ps(_mm256_add_ps(dist0, dist1), _mm256_add_ps(dist2, dist3)));

	distance = s[0] + s[1] + s[2] + s[3] + s[4] + s[5] + s[6] + s[7];

	for (; i < dim; i++)
		distance += HalfToFloat4(ax[i]) * HalfToFloat4(bx[i]);

	return distance;
}

TARGET_F16C static double
HalfvecCosineSimilarityF16c(int dim, half * ax, half * bx)
{
	float		similarity;
	float		norma;
	float		normb;
	int			i;
	float		s0[8];
	float		s1[8];
	float		s2[8];
	int			count = (dim / 16) * 16;
	int			count8 = (dim / 8) * 8;
	__m256		sim0 = _mm256_setzero_ps();
	__m256		sim1 = _mm256_setzero_ps();
	__m256		na0 = _mm256_setzero_ps();
	__m256		na1 = _mm256_setzero_ps();
	__m256		nb0 = _mm256_setzero_ps();
	__m256		nb1 = _mm256_setzero_ps();

	for (i = 0; i < count; i += 16)
	{
		__m128i		axi0 = _mm_loadu_si128((__m128i *) (ax + i));
		__m128i		axi1 = _mm_loadu_si128((__m128i *) (ax + i + 8));
		__m128i		bxi0 = _mm_loadu_si128((__m128i *) (bx + i));
		__m128i		bxi1 = _mm_loadu_si128((__m128i *) (bx + i + 8));

		__m256		axs0 = _mm256_cvtph_ps(axi0);
		__m256		axs1 = _mm256_cvtph_ps(axi1);
		__m256		bxs0 = _mm256_cvtph_ps(bxi0);
		__m256		bxs1 = _mm256_cvtph_ps(bxi1);

		sim0 = _mm256_fmadd_ps(axs0, bxs0, sim0);
		sim1 = _mm256_fmadd_ps(axs1, bxs1, sim1);
		na0 = _mm256_fmadd_ps(axs0, axs0, na0);
		na1 = _mm256_fmadd_ps(axs1, axs1, na1);
		nb0 = _mm256_fmadd_ps(bxs0, bxs0, nb0);
		nb1 = _mm256_fmadd_ps(bxs1, bxs1, nb1);
	}

	for (; i < count8; i += 8)
	{
		__m128i		axi0 = _mm_loadu_si128((__m128i *) (ax + i));
		__m128i		bxi0 = _mm_loadu_si128((__m128i *) (bx + i));

		__m256		axs0 = _mm256_cvtph_ps(axi0);
		__m256		bxs0 = _mm256_cvtph_ps(bxi0);

		sim0 = _mm256_fmadd_ps(axs0, bxs0, sim0);
		na0 = _mm256_fmadd_ps(axs0, axs0, na0);
		nb0 = _mm256_fmadd_ps(bxs0, bxs0, nb0);
	}

	_mm256_storeu_ps(s0, _mm256_add_ps(sim0, sim1));
	similarity = s0[0] + s0[1] + s0[2] + s0[3] + s0[4] + s0[5] + s0[6] + s0[7];

	_mm256_storeu_ps(s1, _mm256_add_ps(na0, na1));
	norma = s1[0] + s1[1] + s1[2] + s1[3] + s1[4] + s1[5] + s1[6] + s1[7];

	_mm256_storeu_ps(s2, _mm256_add_ps(nb0, nb1));
	normb = s2[0] + s2[1] + s2[2] + s2[3] + s2[4] + s2[5] + s2[6] + s2[7];

	/* Auto-vectorized */
	for (; i < dim; i++)
	{
		float		axi = HalfToFloat4(ax[i]);
		float		bxi = HalfToFloat4(bx[i]);

		similarity += axi * bxi;
		norma += axi * axi;
		normb += bxi * bxi;
	}

	/* Use sqrt(a * b) over sqrt(a) * sqrt(b) */
	return (double) similarity / sqrt((double) norma * (double) normb);
}

/* Does not require FMA, but keep logic simple */
TARGET_F16C static float
HalfvecL1DistanceF16c(int dim, half * ax, half * bx)
{
	float		distance;
	int			i;
	float		s[8];
	int			count = (dim / 8) * 8;
	__m256		dist = _mm256_setzero_ps();
	__m256		sign = _mm256_set1_ps(-0.0);

	for (i = 0; i < count; i += 8)
	{
		__m128i		axi = _mm_loadu_si128((__m128i *) (ax + i));
		__m128i		bxi = _mm_loadu_si128((__m128i *) (bx + i));
		__m256		axs = _mm256_cvtph_ps(axi);
		__m256		bxs = _mm256_cvtph_ps(bxi);

		dist = _mm256_add_ps(dist, _mm256_andnot_ps(sign, _mm256_sub_ps(axs, bxs)));
	}

	_mm256_storeu_ps(s, dist);

	distance = s[0] + s[1] + s[2] + s[3] + s[4] + s[5] + s[6] + s[7];

	for (; i < dim; i++)
		distance += fabsf(HalfToFloat4(ax[i]) - HalfToFloat4(bx[i]));

	return distance;
}

#define CPU_FEATURE_FMA     (1 << 12)
#define CPU_FEATURE_OSXSAVE (1 << 27)
#define CPU_FEATURE_AVX     (1 << 28)
#define CPU_FEATURE_F16C    (1 << 29)

#ifdef _MSC_VER
#define TARGET_XSAVE
#else
#define TARGET_XSAVE __attribute__((target("xsave")))
#endif

TARGET_XSAVE static bool
SupportsCpuFeature(unsigned int feature)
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

	/* Now check features */
	return (exx[2] & feature) == feature;
}
#elif defined(HALFVEC_FHM_DISPATCH)
#define TARGET_FHM __attribute__((target("+fp16fml")))

TARGET_FHM static float
HalfvecL2SquaredDistanceFhm(int dim, half * ax, half * bx)
{
	float		distance;
	int			i;
	int			count = (dim / 16) * 16;
	int			count8 = (dim / 8) * 8;
	float32x4_t dist0 = vdupq_n_f32(0.0);
	float32x4_t dist1 = vdupq_n_f32(0.0);
	float32x4_t dist2 = vdupq_n_f32(0.0);
	float32x4_t dist3 = vdupq_n_f32(0.0);
	float32x4_t zero = vdupq_n_f32(0.0);
	float16x8_t one = vdupq_n_f16(1.0);

	for (i = 0; i < count; i += 16)
	{
		float16x8_t axi0 = vld1q_f16((float16_t *) (ax + i));
		float16x8_t axi1 = vld1q_f16((float16_t *) (ax + i + 8));
		float16x8_t bxi0 = vld1q_f16((float16_t *) (bx + i));
		float16x8_t bxi1 = vld1q_f16((float16_t *) (bx + i + 8));

		float32x4_t diff0 = vfmlslq_low_f16(vfmlalq_low_f16(zero, axi0, one), bxi0, one);
		float32x4_t diff1 = vfmlslq_high_f16(vfmlalq_high_f16(zero, axi0, one), bxi0, one);
		float32x4_t diff2 = vfmlslq_low_f16(vfmlalq_low_f16(zero, axi1, one), bxi1, one);
		float32x4_t diff3 = vfmlslq_high_f16(vfmlalq_high_f16(zero, axi1, one), bxi1, one);

		dist0 = vmlaq_f32(dist0, diff0, diff0);
		dist1 = vmlaq_f32(dist1, diff1, diff1);
		dist2 = vmlaq_f32(dist2, diff2, diff2);
		dist3 = vmlaq_f32(dist3, diff3, diff3);
	}

	for (; i < count8; i += 8)
	{
		float16x8_t axi0 = vld1q_f16((float16_t *) (ax + i));
		float16x8_t bxi0 = vld1q_f16((float16_t *) (bx + i));

		float32x4_t diff0 = vfmlslq_low_f16(vfmlalq_low_f16(zero, axi0, one), bxi0, one);
		float32x4_t diff1 = vfmlslq_high_f16(vfmlalq_high_f16(zero, axi0, one), bxi0, one);

		dist0 = vmlaq_f32(dist0, diff0, diff0);
		dist1 = vmlaq_f32(dist1, diff1, diff1);
	}

	distance = vaddvq_f32(vaddq_f32(vaddq_f32(dist0, dist1), vaddq_f32(dist2, dist3)));

	for (; i < dim; i++)
	{
		float		diff = HalfToFloat4(ax[i]) - HalfToFloat4(bx[i]);

		distance += diff * diff;
	}

	return distance;
}

TARGET_FHM static float
HalfvecInnerProductFhm(int dim, half * ax, half * bx)
{
	float		distance;
	int			i;
	int			count = (dim / 16) * 16;
	int			count8 = (dim / 8) * 8;
	float32x4_t dist0 = vdupq_n_f32(0.0);
	float32x4_t dist1 = vdupq_n_f32(0.0);
	float32x4_t dist2 = vdupq_n_f32(0.0);
	float32x4_t dist3 = vdupq_n_f32(0.0);

	for (i = 0; i < count; i += 16)
	{
		float16x8_t axi0 = vld1q_f16((float16_t *) (ax + i));
		float16x8_t axi1 = vld1q_f16((float16_t *) (ax + i + 8));
		float16x8_t bxi0 = vld1q_f16((float16_t *) (bx + i));
		float16x8_t bxi1 = vld1q_f16((float16_t *) (bx + i + 8));

		dist0 = vfmlalq_low_f16(dist0, axi0, bxi0);
		dist1 = vfmlalq_high_f16(dist1, axi0, bxi0);
		dist2 = vfmlalq_low_f16(dist2, axi1, bxi1);
		dist3 = vfmlalq_high_f16(dist3, axi1, bxi1);
	}

	for (; i < count8; i += 8)
	{
		float16x8_t axi0 = vld1q_f16((float16_t *) (ax + i));
		float16x8_t bxi0 = vld1q_f16((float16_t *) (bx + i));

		dist0 = vfmlalq_low_f16(dist0, axi0, bxi0);
		dist1 = vfmlalq_high_f16(dist1, axi0, bxi0);
	}

	distance = vaddvq_f32(vaddq_f32(vaddq_f32(dist0, dist1), vaddq_f32(dist2, dist3)));

	for (; i < dim; i++)
		distance += HalfToFloat4(ax[i]) * HalfToFloat4(bx[i]);

	return distance;
}

TARGET_FHM static double
HalfvecCosineSimilarityFhm(int dim, half * ax, half * bx)
{
	float		similarity;
	float		norma;
	float		normb;
	int			i;
	int			count = (dim / 16) * 16;
	int			count8 = (dim / 8) * 8;
	float32x4_t sim0 = vdupq_n_f32(0.0);
	float32x4_t sim1 = vdupq_n_f32(0.0);
	float32x4_t sim2 = vdupq_n_f32(0.0);
	float32x4_t sim3 = vdupq_n_f32(0.0);
	float32x4_t na0 = vdupq_n_f32(0.0);
	float32x4_t na1 = vdupq_n_f32(0.0);
	float32x4_t na2 = vdupq_n_f32(0.0);
	float32x4_t na3 = vdupq_n_f32(0.0);
	float32x4_t nb0 = vdupq_n_f32(0.0);
	float32x4_t nb1 = vdupq_n_f32(0.0);
	float32x4_t nb2 = vdupq_n_f32(0.0);
	float32x4_t nb3 = vdupq_n_f32(0.0);

	for (i = 0; i < count; i += 16)
	{
		float16x8_t axi0 = vld1q_f16((float16_t *) (ax + i));
		float16x8_t axi1 = vld1q_f16((float16_t *) (ax + i + 8));
		float16x8_t bxi0 = vld1q_f16((float16_t *) (bx + i));
		float16x8_t bxi1 = vld1q_f16((float16_t *) (bx + i + 8));

		sim0 = vfmlalq_low_f16(sim0, axi0, bxi0);
		sim1 = vfmlalq_high_f16(sim1, axi0, bxi0);
		sim2 = vfmlalq_low_f16(sim2, axi1, bxi1);
		sim3 = vfmlalq_high_f16(sim3, axi1, bxi1);
		na0 = vfmlalq_low_f16(na0, axi0, axi0);
		na1 = vfmlalq_high_f16(na1, axi0, axi0);
		na2 = vfmlalq_low_f16(na2, axi1, axi1);
		na3 = vfmlalq_high_f16(na3, axi1, axi1);
		nb0 = vfmlalq_low_f16(nb0, bxi0, bxi0);
		nb1 = vfmlalq_high_f16(nb1, bxi0, bxi0);
		nb2 = vfmlalq_low_f16(nb2, bxi1, bxi1);
		nb3 = vfmlalq_high_f16(nb3, bxi1, bxi1);
	}

	for (; i < count8; i += 8)
	{
		float16x8_t axi0 = vld1q_f16((float16_t *) (ax + i));
		float16x8_t bxi0 = vld1q_f16((float16_t *) (bx + i));

		sim0 = vfmlalq_low_f16(sim0, axi0, bxi0);
		sim1 = vfmlalq_high_f16(sim1, axi0, bxi0);
		na0 = vfmlalq_low_f16(na0, axi0, axi0);
		na1 = vfmlalq_high_f16(na1, axi0, axi0);
		nb0 = vfmlalq_low_f16(nb0, bxi0, bxi0);
		nb1 = vfmlalq_high_f16(nb1, bxi0, bxi0);
	}

	similarity = vaddvq_f32(vaddq_f32(vaddq_f32(sim0, sim1), vaddq_f32(sim2, sim3)));
	norma = vaddvq_f32(vaddq_f32(vaddq_f32(na0, na1), vaddq_f32(na2, na3)));
	normb = vaddvq_f32(vaddq_f32(vaddq_f32(nb0, nb1), vaddq_f32(nb2, nb3)));

	for (; i < dim; i++)
	{
		float		axi = HalfToFloat4(ax[i]);
		float		bxi = HalfToFloat4(bx[i]);

		similarity += axi * bxi;
		norma += axi * axi;
		normb += bxi * bxi;
	}

	/* Use sqrt(a * b) over sqrt(a) * sqrt(b) */
	return (double) similarity / sqrt((double) norma * (double) normb);
}

TARGET_FHM static float
HalfvecL1DistanceFhm(int dim, half * ax, half * bx)
{
	float		distance;
	int			i;
	int			count = (dim / 16) * 16;
	int			count8 = (dim / 8) * 8;
	float32x4_t dist0 = vdupq_n_f32(0.0);
	float32x4_t dist1 = vdupq_n_f32(0.0);
	float32x4_t dist2 = vdupq_n_f32(0.0);
	float32x4_t dist3 = vdupq_n_f32(0.0);
	float32x4_t zero = vdupq_n_f32(0.0);
	float16x8_t one = vdupq_n_f16(1.0);

	for (i = 0; i < count; i += 16)
	{
		float16x8_t axi0 = vld1q_f16((float16_t *) (ax + i));
		float16x8_t axi1 = vld1q_f16((float16_t *) (ax + i + 8));
		float16x8_t bxi0 = vld1q_f16((float16_t *) (bx + i));
		float16x8_t bxi1 = vld1q_f16((float16_t *) (bx + i + 8));

		float32x4_t diff0 = vfmlslq_low_f16(vfmlalq_low_f16(zero, axi0, one), bxi0, one);
		float32x4_t diff1 = vfmlslq_high_f16(vfmlalq_high_f16(zero, axi0, one), bxi0, one);
		float32x4_t diff2 = vfmlslq_low_f16(vfmlalq_low_f16(zero, axi1, one), bxi1, one);
		float32x4_t diff3 = vfmlslq_high_f16(vfmlalq_high_f16(zero, axi1, one), bxi1, one);

		dist0 = vaddq_f32(dist0, vabsq_f32(diff0));
		dist1 = vaddq_f32(dist1, vabsq_f32(diff1));
		dist2 = vaddq_f32(dist2, vabsq_f32(diff2));
		dist3 = vaddq_f32(dist3, vabsq_f32(diff3));
	}

	for (; i < count8; i += 8)
	{
		float16x8_t axi0 = vld1q_f16((float16_t *) (ax + i));
		float16x8_t bxi0 = vld1q_f16((float16_t *) (bx + i));

		float32x4_t diff0 = vfmlslq_low_f16(vfmlalq_low_f16(zero, axi0, one), bxi0, one);
		float32x4_t diff1 = vfmlslq_high_f16(vfmlalq_high_f16(zero, axi0, one), bxi0, one);

		dist0 = vaddq_f32(dist0, vabsq_f32(diff0));
		dist1 = vaddq_f32(dist1, vabsq_f32(diff1));
	}

	distance = vaddvq_f32(vaddq_f32(vaddq_f32(dist0, dist1), vaddq_f32(dist2, dist3)));

	for (; i < dim; i++)
		distance += fabsf(HalfToFloat4(ax[i]) - HalfToFloat4(bx[i]));

	return distance;
}

static bool
SupportsFhm(void)
{
#if defined(__APPLE__)
	int			fhm;
	size_t		size = sizeof(fhm);

	if (sysctlbyname("hw.optional.arm.FEAT_FHM", &fhm, &size, NULL, 0) != 0)
		return false;

	return fhm == 1;
#elif defined(USE_GETAUXVAL)
	return (getauxval(AT_HWCAP) & HWCAP_ASIMDFHM) != 0;
#else
	unsigned long hwcap;

	if (elf_aux_info(AT_HWCAP, &hwcap, sizeof(hwcap)) != 0)
		return false;

	return (hwcap & HWCAP_ASIMDFHM) != 0;
#endif
}
#endif

void
HalfvecInit(void)
{
	/*
	 * Could skip pointer when single function, but no difference in
	 * performance
	 */
	HalfvecL2SquaredDistance = HalfvecL2SquaredDistanceDefault;
	HalfvecInnerProduct = HalfvecInnerProductDefault;
	HalfvecCosineSimilarity = HalfvecCosineSimilarityDefault;
	HalfvecL1Distance = HalfvecL1DistanceDefault;

#ifdef HALFVEC_DISPATCH
	if (SupportsCpuFeature(CPU_FEATURE_AVX | CPU_FEATURE_F16C | CPU_FEATURE_FMA))
	{
		HalfvecL2SquaredDistance = HalfvecL2SquaredDistanceF16c;
		HalfvecInnerProduct = HalfvecInnerProductF16c;
		HalfvecCosineSimilarity = HalfvecCosineSimilarityF16c;
		/* Does not require FMA, but keep logic simple */
		HalfvecL1Distance = HalfvecL1DistanceF16c;
	}
#elif defined(HALFVEC_FHM_DISPATCH)
	if (SupportsFhm())
	{
		HalfvecL2SquaredDistance = HalfvecL2SquaredDistanceFhm;
		HalfvecInnerProduct = HalfvecInnerProductFhm;
		HalfvecCosineSimilarity = HalfvecCosineSimilarityFhm;
		HalfvecL1Distance = HalfvecL1DistanceFhm;
	}
#endif
}
