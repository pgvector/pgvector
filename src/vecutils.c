#include "postgres.h"

#include <float.h>
#include <math.h>

#include "halfvec.h"			/* for USE_TARGET_CLONES */
#include "vecutils.h"

#if defined(USE_TARGET_CLONES) && defined(__x86_64__)
#if defined(USE_ARCH_TARGETS)
#define VECTOR_TARGET_CLONES __attribute__((target_clones("default", "arch=x86-64-v3", "arch=x86-64-v4")))
#else
#define VECTOR_TARGET_CLONES __attribute__((target_clones("default", "fma", "avx512f")))
#endif
#else
#define VECTOR_TARGET_CLONES
#endif

VECTOR_TARGET_CLONES float
VectorL2SquaredDistance(int dim, float *ax, float *bx)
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

VECTOR_TARGET_CLONES float
VectorInnerProduct(int dim, float *ax, float *bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += ax[i] * bx[i];

	return distance;
}

static pg_noinline double
VectorCosineSimilarityDouble(int dim, float *ax, float *bx)
{
	double		similarity = 0.0;
	double		norma = 0.0;
	double		normb = 0.0;

	for (int i = 0; i < dim; i++)
	{
		double		axi = (double) ax[i];
		double		bxi = (double) bx[i];

		similarity += axi * bxi;
		norma += axi * axi;
		normb += bxi * bxi;
	}

	return similarity / sqrt(norma * normb);
}

VECTOR_TARGET_CLONES double
VectorCosineSimilarity(int dim, float *ax, float *bx)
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

	/* Fallback to double precision on overflow or subnormal norm */
#ifdef _MSC_VER
	/* /fp:fast may optimize away isfinite(); check IEEE-754 binary32 bits */
	{
		uint32		bs,
					ba,
					bb;

		memcpy(&bs, &similarity, sizeof(bs));
		memcpy(&ba, &norma, sizeof(ba));
		memcpy(&bb, &normb, sizeof(bb));
		if (unlikely(((bs & 0x7f800000u) == 0x7f800000u) ||
					 ((ba - 0x00800000u) >= 0x7f000000u) ||
					 ((bb - 0x00800000u) >= 0x7f000000u)))
			return VectorCosineSimilarityDouble(dim, ax, bx);
	}
#else
	if (unlikely(!isfinite((double) similarity + (double) norma + (double) normb) || norma < FLT_MIN || normb < FLT_MIN))
		return VectorCosineSimilarityDouble(dim, ax, bx);
#endif

	/* Use sqrt(a * b) over sqrt(a) * sqrt(b) */
	return (double) similarity / sqrt((double) norma * (double) normb);
}

/* Does not require FMA, but keep logic simple */
VECTOR_TARGET_CLONES float
VectorL1Distance(int dim, float *ax, float *bx)
{
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += fabsf(ax[i] - bx[i]);

	return distance;
}
