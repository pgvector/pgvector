#include "postgres.h"

#include <math.h>

#include "halfvec.h"			/* for USE_DISPATCH and USE_TARGET_CLONES */
#include "vecutils.h"

#if defined(USE_DISPATCH) && defined(USE_SVE) && (defined(USE_GETAUXVAL) || defined(USE_ELF_AUX_INFO))
#include <arm_sve.h>
#include <sys/auxv.h>

#if defined(AT_HWCAP) && defined(HWCAP_SVE)
#define VECTOR_SVE_DISPATCH
#endif
#endif

#if defined(USE_TARGET_CLONES) && defined(__x86_64__)
#if defined(USE_ARCH_TARGETS)
#define VECTOR_TARGET __attribute__((target_clones("default", "arch=x86-64-v3", "arch=x86-64-v4")))
#else
#define VECTOR_TARGET __attribute__((target_clones("default", "fma", "avx512f")))
#endif
#elif defined(__aarch64__) && defined(__GNUC__) && __GNUC__ >= 12
/* Use multiple accumulators */
#define VECTOR_TARGET __attribute__((target("tune=neoverse-v1")))
#else
#define VECTOR_TARGET
#endif

#ifdef VECTOR_SVE_DISPATCH
#define VECTOR_NOINLINE pg_noinline
#else
#define VECTOR_NOINLINE
#endif

float		(*VectorL2SquaredDistance) (int dim, float *ax, float *bx);
float		(*VectorInnerProduct) (int dim, float *ax, float *bx);
double		(*VectorCosineSimilarity) (int dim, float *ax, float *bx);
float		(*VectorL1Distance) (int dim, float *ax, float *bx);

VECTOR_TARGET VECTOR_NOINLINE static float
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

VECTOR_TARGET VECTOR_NOINLINE static float
VectorInnerProductDefault(int dim, float *ax, float *bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += ax[i] * bx[i];

	return distance;
}

VECTOR_TARGET VECTOR_NOINLINE static double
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

/* Does not require FMA, but keep logic simple */
VECTOR_TARGET VECTOR_NOINLINE static float
VectorL1DistanceDefault(int dim, float *ax, float *bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += fabsf(ax[i] - bx[i]);

	return distance;
}

#ifdef VECTOR_SVE_DISPATCH
#define TARGET_SVE __attribute__((target("+sve")))

#define VECTOR_SVE_MIN_DIM 16
#define VECTOR_SVE_COSINE_MIN_DIM 176
#define VECTOR_SVE_COSINE_LARGE_DIM 512

#define SVE_SUM(a, b, c, d, pt) svaddv_f32(pt, svadd_f32_x(pt, svadd_f32_x(pt, a, b), svadd_f32_x(pt, c, d)))

typedef enum VectorSveOp
{
	VECTOR_SVE_L2,
	VECTOR_SVE_INNER_PRODUCT,
	VECTOR_SVE_L1
}			VectorSveOp;

TARGET_SVE static pg_attribute_always_inline svfloat32_t
VectorSveStep(VectorSveOp op, svbool_t pg, svfloat32_t acc, svfloat32_t a, svfloat32_t b)
{
	switch (op)
	{
		case VECTOR_SVE_L2:
			{
				svfloat32_t d = svsub_f32_x(pg, a, b);

				return svmla_f32_x(pg, acc, d, d);
			}
		case VECTOR_SVE_INNER_PRODUCT:
			return svmla_f32_x(pg, acc, a, b);
		case VECTOR_SVE_L1:
			return svadd_f32_x(pg, acc, svabd_f32_x(pg, a, b));
	}

	pg_unreachable();
}

TARGET_SVE static pg_attribute_always_inline float
VectorSveDistance(VectorSveOp op, int dim, float *ax, float *bx)
{
	svbool_t	all = svptrue_b32();
	int			vl = (int) svcntw();
	int			i = 0;
	svfloat32_t acc0,
				acc1,
				acc2,
				acc3;

	acc0 = acc1 = acc2 = acc3 = svdup_n_f32(0.0f);

	for (; i + 4 * vl <= dim; i += 4 * vl)
	{
		acc0 = VectorSveStep(op, all, acc0, svld1_vnum_f32(all, ax + i, 0), svld1_vnum_f32(all, bx + i, 0));
		acc1 = VectorSveStep(op, all, acc1, svld1_vnum_f32(all, ax + i, 1), svld1_vnum_f32(all, bx + i, 1));
		acc2 = VectorSveStep(op, all, acc2, svld1_vnum_f32(all, ax + i, 2), svld1_vnum_f32(all, bx + i, 2));
		acc3 = VectorSveStep(op, all, acc3, svld1_vnum_f32(all, ax + i, 3), svld1_vnum_f32(all, bx + i, 3));
	}

	for (; i < dim; i += vl)
	{
		svbool_t	pg = svwhilelt_b32_s32(i, dim);

		acc0 = VectorSveStep(op, all, acc0, svld1_f32(pg, ax + i), svld1_f32(pg, bx + i));
	}

	return SVE_SUM(acc0, acc1, acc2, acc3, all);
}

TARGET_SVE static float
VectorL2SquaredDistanceSve(int dim, float *ax, float *bx)
{
	if (dim < VECTOR_SVE_MIN_DIM)
		return VectorL2SquaredDistanceDefault(dim, ax, bx);

	return VectorSveDistance(VECTOR_SVE_L2, dim, ax, bx);
}

TARGET_SVE static float
VectorInnerProductSve(int dim, float *ax, float *bx)
{
	if (dim < VECTOR_SVE_MIN_DIM)
		return VectorInnerProductDefault(dim, ax, bx);

	return VectorSveDistance(VECTOR_SVE_INNER_PRODUCT, dim, ax, bx);
}

TARGET_SVE static float
VectorL1DistanceSve(int dim, float *ax, float *bx)
{
	if (dim < VECTOR_SVE_MIN_DIM)
		return VectorL1DistanceDefault(dim, ax, bx);

	return VectorSveDistance(VECTOR_SVE_L1, dim, ax, bx);
}

#define SVE_COSINE_STEP(pg, s, na, nb, a, b) \
	do { \
		s = svmla_f32_x(pg, s, a, b); \
		na = svmla_f32_x(pg, na, a, a); \
		nb = svmla_f32_x(pg, nb, b, b); \
	} while (0)

TARGET_SVE static pg_attribute_always_inline double
VectorSveCosine(int nacc, int dim, float *ax, float *bx)
{
	svbool_t	all = svptrue_b32();
	int			vl = (int) svcntw();
	int			i = 0;
	svfloat32_t s0,
				s1,
				s2,
				s3,
				na0,
				na1,
				na2,
				na3,
				nb0,
				nb1,
				nb2,
				nb3;
	float		similarity;
	float		norma;
	float		normb;

	s0 = s1 = s2 = s3 = na0 = na1 = na2 = na3 = nb0 = nb1 = nb2 = nb3 = svdup_n_f32(0.0f);

	for (; i + 4 * vl <= dim; i += 4 * vl)
	{
		svfloat32_t a0 = svld1_vnum_f32(all, ax + i, 0);
		svfloat32_t a1 = svld1_vnum_f32(all, ax + i, 1);
		svfloat32_t a2 = svld1_vnum_f32(all, ax + i, 2);
		svfloat32_t a3 = svld1_vnum_f32(all, ax + i, 3);
		svfloat32_t b0 = svld1_vnum_f32(all, bx + i, 0);
		svfloat32_t b1 = svld1_vnum_f32(all, bx + i, 1);
		svfloat32_t b2 = svld1_vnum_f32(all, bx + i, 2);
		svfloat32_t b3 = svld1_vnum_f32(all, bx + i, 3);

		SVE_COSINE_STEP(all, s0, na0, nb0, a0, b0);
		SVE_COSINE_STEP(all, s1, na1, nb1, a1, b1);
		if (nacc == 4)
		{
			SVE_COSINE_STEP(all, s2, na2, nb2, a2, b2);
			SVE_COSINE_STEP(all, s3, na3, nb3, a3, b3);
		}
		else
		{
			SVE_COSINE_STEP(all, s0, na0, nb0, a2, b2);
			SVE_COSINE_STEP(all, s1, na1, nb1, a3, b3);
		}
	}

	for (; i < dim; i += vl)
	{
		svbool_t	pg = svwhilelt_b32_s32(i, dim);
		svfloat32_t a = svld1_f32(pg, ax + i);
		svfloat32_t b = svld1_f32(pg, bx + i);

		SVE_COSINE_STEP(all, s0, na0, nb0, a, b);
	}

	if (nacc == 4)
	{
		similarity = SVE_SUM(s0, s1, s2, s3, all);
		norma = SVE_SUM(na0, na1, na2, na3, all);
		normb = SVE_SUM(nb0, nb1, nb2, nb3, all);
	}
	else
	{
		similarity = svaddv_f32(all, svadd_f32_x(all, s0, s1));
		norma = svaddv_f32(all, svadd_f32_x(all, na0, na1));
		normb = svaddv_f32(all, svadd_f32_x(all, nb0, nb1));
	}

	return (double) similarity / sqrt((double) norma * (double) normb);
}

pg_noinline TARGET_SVE static double
VectorCosineSimilaritySveLarge(int dim, float *ax, float *bx)
{
	return VectorSveCosine(4, dim, ax, bx);
}

TARGET_SVE static double
VectorCosineSimilaritySve(int dim, float *ax, float *bx)
{
	if (dim < VECTOR_SVE_COSINE_MIN_DIM)
		return VectorCosineSimilarityDefault(dim, ax, bx);

	if (dim >= VECTOR_SVE_COSINE_LARGE_DIM)
		return VectorCosineSimilaritySveLarge(dim, ax, bx);

	return VectorSveCosine(2, dim, ax, bx);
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

/*
 * Vector length in bits. Only call when SVE is supported.
 */
TARGET_SVE static int
SveVectorBits(void)
{
	return (int) svcntb() * 8;
}
#endif

void
VectorInit(void)
{
	VectorL2SquaredDistance = VectorL2SquaredDistanceDefault;
	VectorInnerProduct = VectorInnerProductDefault;
	VectorCosineSimilarity = VectorCosineSimilarityDefault;
	VectorL1Distance = VectorL1DistanceDefault;

#ifdef VECTOR_SVE_DISPATCH

	/*
	 * With 128-bit SVE, the auto-vectorized Neon code is as fast or faster,
	 * so only use SVE for wider vectors
	 */
	if (SupportsSve() && SveVectorBits() > 128)
	{
		VectorL2SquaredDistance = VectorL2SquaredDistanceSve;
		VectorInnerProduct = VectorInnerProductSve;
		VectorCosineSimilarity = VectorCosineSimilaritySve;
		VectorL1Distance = VectorL1DistanceSve;
	}
#endif
}