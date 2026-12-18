#include "postgres.h"

#include <math.h>

#include "halfvec.h"			/* for USE_DISPATCH */
#include "vecutils.h"

#if defined(USE_DISPATCH) && (defined(__x86_64__) || defined(_M_AMD64))
#include <immintrin.h>

#if defined(USE__GET_CPUID)
#include <cpuid.h>
#else
#include <intrin.h>
#endif

#define VECTOR_FMA_DISPATCH
#endif

#if defined(USE_DISPATCH) && defined(USE_NEON)
#include <arm_neon.h>

#define VECTOR_NEON_DISPATCH
#endif

float		(*VectorL2SquaredDistance) (int dim, float *ax, float *bx);
float		(*VectorInnerProduct) (int dim, float *ax, float *bx);
double		(*VectorCosineSimilarity) (int dim, float *ax, float *bx);
float		(*VectorL1Distance) (int dim, float *ax, float *bx);

static float
VectorL2SquaredDistanceDefault(int dim, float *ax, float *bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
	{
		float		diff = ax[i] - bx[i];

		distance += diff * diff;
	}

	return distance;
}

static float
VectorInnerProductDefault(int dim, float *ax, float *bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += ax[i] * bx[i];

	return distance;
}

static double
VectorCosineSimilarityDefault(int dim, float *ax, float *bx)
{
	float		similarity = 0.0;
	float		norma = 0.0;
	float		normb = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
	{
		similarity += ax[i] * bx[i];
		norma += ax[i] * ax[i];
		normb += bx[i] * bx[i];
	}

	/* Use sqrt(a * b) over sqrt(a) * sqrt(b) */
	return (double) similarity / sqrt((double) norma * (double) normb);
}

static float
VectorL1DistanceDefault(int dim, float *ax, float *bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += fabsf(ax[i] - bx[i]);

	return distance;
}

#ifdef VECTOR_FMA_DISPATCH
#ifdef _MSC_VER
#define TARGET_FMA
#else
#define TARGET_FMA __attribute__((target("avx,fma")))
#endif

TARGET_FMA static float
VectorL2SquaredDistanceFma(int dim, float *ax, float *bx)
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
		__m256		axi0 = _mm256_loadu_ps(ax + i);
		__m256		axi1 = _mm256_loadu_ps(ax + i + 8);
		__m256		axi2 = _mm256_loadu_ps(ax + i + 16);
		__m256		axi3 = _mm256_loadu_ps(ax + i + 24);
		__m256		bxi0 = _mm256_loadu_ps(bx + i);
		__m256		bxi1 = _mm256_loadu_ps(bx + i + 8);
		__m256		bxi2 = _mm256_loadu_ps(bx + i + 16);
		__m256		bxi3 = _mm256_loadu_ps(bx + i + 24);

		__m256		diff0 = _mm256_sub_ps(axi0, bxi0);
		__m256		diff1 = _mm256_sub_ps(axi1, bxi1);
		__m256		diff2 = _mm256_sub_ps(axi2, bxi2);
		__m256		diff3 = _mm256_sub_ps(axi3, bxi3);

		dist0 = _mm256_fmadd_ps(diff0, diff0, dist0);
		dist1 = _mm256_fmadd_ps(diff1, diff1, dist1);
		dist2 = _mm256_fmadd_ps(diff2, diff2, dist2);
		dist3 = _mm256_fmadd_ps(diff3, diff3, dist3);
	}

	for (; i < count8; i += 8)
	{
		__m256		axi0 = _mm256_loadu_ps(ax + i);
		__m256		bxi0 = _mm256_loadu_ps(bx + i);

		__m256		diff0 = _mm256_sub_ps(axi0, bxi0);

		dist0 = _mm256_fmadd_ps(diff0, diff0, dist0);
	}

	_mm256_storeu_ps(s, _mm256_add_ps(_mm256_add_ps(dist0, dist1), _mm256_add_ps(dist2, dist3)));

	distance = s[0] + s[1] + s[2] + s[3] + s[4] + s[5] + s[6] + s[7];

	for (; i < dim; i++)
	{
		float		diff = ax[i] - bx[i];

		distance += diff * diff;
	}

	return distance;
}

TARGET_FMA static float
VectorInnerProductFma(int dim, float *ax, float *bx)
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
		__m256		axi0 = _mm256_loadu_ps(ax + i);
		__m256		axi1 = _mm256_loadu_ps(ax + i + 8);
		__m256		axi2 = _mm256_loadu_ps(ax + i + 16);
		__m256		axi3 = _mm256_loadu_ps(ax + i + 24);
		__m256		bxi0 = _mm256_loadu_ps(bx + i);
		__m256		bxi1 = _mm256_loadu_ps(bx + i + 8);
		__m256		bxi2 = _mm256_loadu_ps(bx + i + 16);
		__m256		bxi3 = _mm256_loadu_ps(bx + i + 24);

		dist0 = _mm256_fmadd_ps(axi0, bxi0, dist0);
		dist1 = _mm256_fmadd_ps(axi1, bxi1, dist1);
		dist2 = _mm256_fmadd_ps(axi2, bxi2, dist2);
		dist3 = _mm256_fmadd_ps(axi3, bxi3, dist3);
	}

	for (; i < count8; i += 8)
	{
		__m256		axi0 = _mm256_loadu_ps(ax + i);
		__m256		bxi0 = _mm256_loadu_ps(bx + i);

		dist0 = _mm256_fmadd_ps(axi0, bxi0, dist0);
	}

	_mm256_storeu_ps(s, _mm256_add_ps(_mm256_add_ps(dist0, dist1), _mm256_add_ps(dist2, dist3)));

	distance = s[0] + s[1] + s[2] + s[3] + s[4] + s[5] + s[6] + s[7];

	for (; i < dim; i++)
		distance += ax[i] * bx[i];

	return distance;
}

TARGET_FMA static double
VectorCosineSimilarityFma(int dim, float *ax, float *bx)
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
		__m256		axi0 = _mm256_loadu_ps(ax + i);
		__m256		axi1 = _mm256_loadu_ps(ax + i + 8);
		__m256		bxi0 = _mm256_loadu_ps(bx + i);
		__m256		bxi1 = _mm256_loadu_ps(bx + i + 8);

		sim0 = _mm256_fmadd_ps(axi0, bxi0, sim0);
		sim1 = _mm256_fmadd_ps(axi1, bxi1, sim1);
		na0 = _mm256_fmadd_ps(axi0, axi0, na0);
		na1 = _mm256_fmadd_ps(axi1, axi1, na1);
		nb0 = _mm256_fmadd_ps(bxi0, bxi0, nb0);
		nb1 = _mm256_fmadd_ps(bxi1, bxi1, nb1);
	}

	for (; i < count8; i += 8)
	{
		__m256		axi0 = _mm256_loadu_ps(ax + i);
		__m256		bxi0 = _mm256_loadu_ps(bx + i);

		sim0 = _mm256_fmadd_ps(axi0, bxi0, sim0);
		na0 = _mm256_fmadd_ps(axi0, axi0, na0);
		nb0 = _mm256_fmadd_ps(bxi0, bxi0, nb0);
	}

	_mm256_storeu_ps(s0, _mm256_add_ps(sim0, sim1));
	similarity = s0[0] + s0[1] + s0[2] + s0[3] + s0[4] + s0[5] + s0[6] + s0[7];

	_mm256_storeu_ps(s1, _mm256_add_ps(na0, na1));
	norma = s1[0] + s1[1] + s1[2] + s1[3] + s1[4] + s1[5] + s1[6] + s1[7];

	_mm256_storeu_ps(s2, _mm256_add_ps(nb0, nb1));
	normb = s2[0] + s2[1] + s2[2] + s2[3] + s2[4] + s2[5] + s2[6] + s2[7];

	for (; i < dim; i++)
	{
		similarity += ax[i] * bx[i];
		norma += ax[i] * ax[i];
		normb += bx[i] * bx[i];
	}

	/* Use sqrt(a * b) over sqrt(a) * sqrt(b) */
	return (double) similarity / sqrt((double) norma * (double) normb);
}

/* Does not require FMA, but keep logic simple */
TARGET_FMA static float
VectorL1DistanceFma(int dim, float *ax, float *bx)
{
	float		distance;
	int			i;
	float		s[8];
	int			count = (dim / 8) * 8;
	__m256		dist = _mm256_setzero_ps();
	__m256		sign = _mm256_set1_ps(-0.0);

	for (i = 0; i < count; i += 8)
	{
		__m256		axi = _mm256_loadu_ps(ax + i);
		__m256		bxi = _mm256_loadu_ps(bx + i);

		dist = _mm256_add_ps(dist, _mm256_andnot_ps(sign, _mm256_sub_ps(axi, bxi)));
	}

	_mm256_storeu_ps(s, dist);

	distance = s[0] + s[1] + s[2] + s[3] + s[4] + s[5] + s[6] + s[7];

	for (; i < dim; i++)
		distance += fabsf(ax[i] - bx[i]);

	return distance;
}

#define CPU_FEATURE_FMA     (1 << 12)
#define CPU_FEATURE_OSXSAVE (1 << 27)
#define CPU_FEATURE_AVX     (1 << 28)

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
#endif

#ifdef VECTOR_NEON_DISPATCH
static float
VectorInnerProductNeon(int dim, float *ax, float *bx)
{
	float		distance;
	int			i;
	int			count = (dim / 16) * 16;
	int			count4 = (dim / 4) * 4;
	float32x4_t dist0 = vdupq_n_f32(0.0);
	float32x4_t dist1 = vdupq_n_f32(0.0);
	float32x4_t dist2 = vdupq_n_f32(0.0);
	float32x4_t dist3 = vdupq_n_f32(0.0);

	for (i = 0; i < count; i += 16)
	{
		float32x4_t axi0 = vld1q_f32((float32_t *) (ax + i));
		float32x4_t axi1 = vld1q_f32((float32_t *) (ax + i + 4));
		float32x4_t axi2 = vld1q_f32((float32_t *) (ax + i + 8));
		float32x4_t axi3 = vld1q_f32((float32_t *) (ax + i + 12));
		float32x4_t bxi0 = vld1q_f32((float32_t *) (bx + i));
		float32x4_t bxi1 = vld1q_f32((float32_t *) (bx + i + 4));
		float32x4_t bxi2 = vld1q_f32((float32_t *) (bx + i + 8));
		float32x4_t bxi3 = vld1q_f32((float32_t *) (bx + i + 12));

		dist0 = vfmaq_f32(dist0, axi0, bxi0);
		dist1 = vfmaq_f32(dist1, axi1, bxi1);
		dist2 = vfmaq_f32(dist2, axi2, bxi2);
		dist3 = vfmaq_f32(dist3, axi3, bxi3);
	}

	for (; i < count4; i += 4)
	{
		float32x4_t axi0 = vld1q_f32((float32_t *) (ax + i));
		float32x4_t bxi0 = vld1q_f32((float32_t *) (bx + i));

		dist0 = vfmaq_f32(dist0, axi0, bxi0);
	}

	distance = vaddvq_f32(vaddq_f32(vaddq_f32(dist0, dist1), vaddq_f32(dist2, dist3)));

#pragma GCC novector
#pragma clang loop vectorize(disable)
	for (; i < dim; i++)
		distance += ax[i] * bx[i];

	return distance;
}
#endif

void
VectorInit(void)
{
	/*
	 * Could skip pointer when single function, but no difference in
	 * performance
	 */
	VectorL2SquaredDistance = VectorL2SquaredDistanceDefault;
	VectorInnerProduct = VectorInnerProductDefault;
	VectorCosineSimilarity = VectorCosineSimilarityDefault;
	VectorL1Distance = VectorL1DistanceDefault;

#ifdef VECTOR_FMA_DISPATCH
	if (SupportsCpuFeature(CPU_FEATURE_AVX | CPU_FEATURE_FMA))
	{
		VectorL2SquaredDistance = VectorL2SquaredDistanceFma;
		VectorInnerProduct = VectorInnerProductFma;
		VectorCosineSimilarity = VectorCosineSimilarityFma;
		/* Does not require FMA, but keep logic simple */
		VectorL1Distance = VectorL1DistanceFma;
	}
#endif

#ifdef VECTOR_NEON_DISPATCH
	VectorInnerProduct = VectorInnerProductNeon;
#endif
}
