#include "postgres.h"

#include <float.h>
#include <math.h>

#include "sparseutils.h"
#include "utils/float.h"

float
SparsevecL2SquaredDistance(SparseVector * a, SparseVector * b)
{
	float	   *ax = SPARSEVEC_VALUES(a);
	float	   *bx = SPARSEVEC_VALUES(b);
	float		distance = 0.0;
	int			bpos = 0;

	for (int i = 0; i < a->nnz; i++)
	{
		int32		ai = a->indices[i];
		int32		bi = -1;

		for (int j = bpos; j < b->nnz; j++)
		{
			bi = b->indices[j];

			if (ai == bi)
			{
				float		diff = ax[i] - bx[j];

				distance += diff * diff;
			}
			else if (ai > bi)
				distance += bx[j] * bx[j];

			/* Update start for next iteration */
			if (ai >= bi)
				bpos = j + 1;

			/* Found or passed it */
			if (bi >= ai)
				break;
		}

		if (ai != bi)
			distance += ax[i] * ax[i];
	}

	for (int j = bpos; j < b->nnz; j++)
		distance += bx[j] * bx[j];

	return distance;
}

float
SparsevecInnerProduct(SparseVector * a, SparseVector * b)
{
	float	   *ax = SPARSEVEC_VALUES(a);
	float	   *bx = SPARSEVEC_VALUES(b);
	float		distance = 0.0;
	int			bpos = 0;

	for (int i = 0; i < a->nnz; i++)
	{
		int32		ai = a->indices[i];

		for (int j = bpos; j < b->nnz; j++)
		{
			int32		bi = b->indices[j];

			/* Only update when the same index */
			if (ai == bi)
				distance += ax[i] * bx[j];

			/* Update start for next iteration */
			if (ai >= bi)
				bpos = j + 1;

			/* Found or passed it */
			if (bi >= ai)
				break;
		}
	}

	return distance;
}

static pg_noinline double
SparsevecCosineSimilarityDouble(SparseVector * a, SparseVector * b)
{
	float	   *ax = SPARSEVEC_VALUES(a);
	float	   *bx = SPARSEVEC_VALUES(b);
	double		similarity = 0.0;
	double		norma = 0.0;
	double		normb = 0.0;
	int			bpos = 0;

	if (a->nnz == 0 || b->nnz == 0)
		return get_float8_nan();

	for (int i = 0; i < a->nnz; i++)
	{
		double		axi = (double) ax[i];
		int32		ai = a->indices[i];

		norma += axi * axi;

		while (bpos < b->nnz && b->indices[bpos] < ai)
			bpos++;

		if (bpos < b->nnz && b->indices[bpos] == ai)
		{
			similarity += axi * (double) bx[bpos];
			bpos++;
		}
	}

	for (int i = 0; i < b->nnz; i++)
	{
		double		bxi = (double) bx[i];

		normb += bxi * bxi;
	}

	return similarity / sqrt(norma * normb);
}

double
SparsevecCosineSimilarity(SparseVector * a, SparseVector * b)
{
	float	   *ax = SPARSEVEC_VALUES(a);
	float	   *bx = SPARSEVEC_VALUES(b);
	float		norma = 0.0;
	float		normb = 0.0;
	float		similarity;

	similarity = SparsevecInnerProduct(a, b);

	/* Auto-vectorized */
	for (int i = 0; i < a->nnz; i++)
		norma += ax[i] * ax[i];

	/* Auto-vectorized */
	for (int i = 0; i < b->nnz; i++)
		normb += bx[i] * bx[i];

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
			return SparsevecCosineSimilarityDouble(a, b);
	}
#else
	if (unlikely(!isfinite(similarity) || !isfinite(norma) || !isfinite(normb) || norma < FLT_MIN || normb < FLT_MIN))
		return SparsevecCosineSimilarityDouble(a, b);
#endif

	/* Use sqrt(a * b) over sqrt(a) * sqrt(b) */
	return (double) similarity / sqrt((double) norma * (double) normb);
}

float
SparsevecL1Distance(SparseVector * a, SparseVector * b)
{
	float	   *ax = SPARSEVEC_VALUES(a);
	float	   *bx = SPARSEVEC_VALUES(b);
	float		distance = 0.0;
	int			bpos = 0;

	for (int i = 0; i < a->nnz; i++)
	{
		int32		ai = a->indices[i];
		int32		bi = -1;

		for (int j = bpos; j < b->nnz; j++)
		{
			bi = b->indices[j];

			if (ai == bi)
				distance += fabsf(ax[i] - bx[j]);
			else if (ai > bi)
				distance += fabsf(bx[j]);

			/* Update start for next iteration */
			if (ai >= bi)
				bpos = j + 1;

			/* Found or passed it */
			if (bi >= ai)
				break;
		}

		if (ai != bi)
			distance += fabsf(ax[i]);
	}

	for (int j = bpos; j < b->nnz; j++)
		distance += fabsf(bx[j]);

	return distance;
}
