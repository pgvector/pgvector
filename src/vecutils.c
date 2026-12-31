#include "postgres.h"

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
#if defined(__GNUC__) && !defined(__clang__)
	float		d0 = 0.0;
	float		d1 = 0.0;
	float		d2 = 0.0;
	float		d3 = 0.0;
	int			q = dim / 4;
	float	   *ax1 = ax + q;
	float	   *ax2 = ax + 2 * q;
	float	   *ax3 = ax + 3 * q;
	float	   *bx1 = bx + q;
	float	   *bx2 = bx + 2 * q;
	float	   *bx3 = bx + 3 * q;
	float		distance;

	/* Auto-vectorized with 4 accumulators */
	for (int i = 0; i < q; i++)
	{
		float		diff0 = ax[i] - bx[i];
		float		diff1 = ax1[i] - bx1[i];
		float		diff2 = ax2[i] - bx2[i];
		float		diff3 = ax3[i] - bx3[i];

		d0 += diff0 * diff0;
		d1 += diff1 * diff1;
		d2 += diff2 * diff2;
		d3 += diff3 * diff3;
	}

	distance = (d0 + d1) + (d2 + d3);

	for (int i = 4 * q; i < dim; i++)
	{
		float		diff = ax[i] - bx[i];

		distance += diff * diff;
	}

	return distance;
#else
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
	{
		float		diff = ax[i] - bx[i];

		distance += diff * diff;
	}

	return distance;
#endif
}

VECTOR_TARGET_CLONES float
VectorInnerProduct(int dim, float *ax, float *bx)
{
#if defined(__GNUC__) && !defined(__clang__)
	float		d0 = 0.0;
	float		d1 = 0.0;
	float		d2 = 0.0;
	float		d3 = 0.0;
	int			q = dim / 4;
	float	   *ax1 = ax + q;
	float	   *ax2 = ax + 2 * q;
	float	   *ax3 = ax + 3 * q;
	float	   *bx1 = bx + q;
	float	   *bx2 = bx + 2 * q;
	float	   *bx3 = bx + 3 * q;
	float		distance;

	/* Auto-vectorized with 4 accumulators */
	for (int i = 0; i < q; i++)
	{
		d0 += ax[i] * bx[i];
		d1 += ax1[i] * bx1[i];
		d2 += ax2[i] * bx2[i];
		d3 += ax3[i] * bx3[i];
	}

	distance = (d0 + d1) + (d2 + d3);

	for (int i = 4 * q; i < dim; i++)
		distance += ax[i] * bx[i];

	return distance;
#else
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += ax[i] * bx[i];

	return distance;
#endif
}

VECTOR_TARGET_CLONES double
VectorCosineSimilarity(int dim, float *ax, float *bx)
{
#if defined(__GNUC__) && !defined(__clang__)
	float		s0 = 0.0;
	float		s1 = 0.0;
	float		s2 = 0.0;
	float		s3 = 0.0;
	float		na0 = 0.0;
	float		na1 = 0.0;
	float		na2 = 0.0;
	float		na3 = 0.0;
	float		nb0 = 0.0;
	float		nb1 = 0.0;
	float		nb2 = 0.0;
	float		nb3 = 0.0;
	int			q = dim / 4;
	float	   *ax1 = ax + q;
	float	   *ax2 = ax + 2 * q;
	float	   *ax3 = ax + 3 * q;
	float	   *bx1 = bx + q;
	float	   *bx2 = bx + 2 * q;
	float	   *bx3 = bx + 3 * q;
	float		similarity;
	float		norma;
	float		normb;

	/* Auto-vectorized with 4 accumulators */
	for (int i = 0; i < q; i++)
	{
		s0 += ax[i] * bx[i];
		s1 += ax1[i] * bx1[i];
		s2 += ax2[i] * bx2[i];
		s3 += ax3[i] * bx3[i];
		na0 += ax[i] * ax[i];
		na1 += ax1[i] * ax1[i];
		na2 += ax2[i] * ax2[i];
		na3 += ax3[i] * ax3[i];
		nb0 += bx[i] * bx[i];
		nb1 += bx1[i] * bx1[i];
		nb2 += bx2[i] * bx2[i];
		nb3 += bx3[i] * bx3[i];
	}

	similarity = (s0 + s1) + (s2 + s3);
	norma = (na0 + na1) + (na2 + na3);
	normb = (nb0 + nb1) + (nb2 + nb3);

	for (int i = 4 * q; i < dim; i++)
	{
		similarity += ax[i] * bx[i];
		norma += ax[i] * ax[i];
		normb += bx[i] * bx[i];
	}
#else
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
#endif

	/* Use sqrt(a * b) over sqrt(a) * sqrt(b) */
	return (double) similarity / sqrt((double) norma * (double) normb);
}

/* Does not require FMA, but keep logic simple */
VECTOR_TARGET_CLONES float
VectorL1Distance(int dim, float *ax, float *bx)
{
#if defined(__GNUC__) && !defined(__clang__)
	float		d0 = 0.0;
	float		d1 = 0.0;
	float		d2 = 0.0;
	float		d3 = 0.0;
	int			q = dim / 4;
	float	   *ax1 = ax + q;
	float	   *ax2 = ax + 2 * q;
	float	   *ax3 = ax + 3 * q;
	float	   *bx1 = bx + q;
	float	   *bx2 = bx + 2 * q;
	float	   *bx3 = bx + 3 * q;
	float		distance;

	/* Auto-vectorized with 4 accumulators */
	for (int i = 0; i < q; i++)
	{
		d0 += fabsf(ax[i] - bx[i]);
		d1 += fabsf(ax1[i] - bx1[i]);
		d2 += fabsf(ax2[i] - bx2[i]);
		d3 += fabsf(ax3[i] - bx3[i]);
	}

	distance = (d0 + d1) + (d2 + d3);

	for (int i = 4 * q; i < dim; i++)
		distance += fabsf(ax[i] - bx[i]);

	return distance;
#else
	float		distance = 0.0;

	/* Auto-vectorized */
	for (int i = 0; i < dim; i++)
		distance += fabsf(ax[i] - bx[i]);

	return distance;
#endif
}
