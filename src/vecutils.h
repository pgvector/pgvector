#ifndef VECUTILS_H
#define VECUTILS_H

#include "fmgr.h"

#define PG_GETARG_VECTOR_DIST_P(x)	((Vector *) DetoastDistanceArg(fcinfo, x))
#define PG_GETARG_HALFVEC_DIST_P(x)	((HalfVector *) DetoastDistanceArg(fcinfo, x))
#define PG_GETARG_SPARSEVEC_DIST_P(x)	((SparseVector *) DetoastDistanceArg(fcinfo, x))

float		VectorL2SquaredDistance(int dim, float *ax, float *bx);
float		VectorInnerProduct(int dim, float *ax, float *bx);
double		VectorCosineSimilarity(int dim, float *ax, float *bx);
float		VectorL1Distance(int dim, float *ax, float *bx);
struct varlena *DetoastDistanceArg(FunctionCallInfo fcinfo, int n);

#endif
