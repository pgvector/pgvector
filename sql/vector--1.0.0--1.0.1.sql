-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "ALTER EXTENSION vector UPDATE TO '1.0.1'" to load this file. \quit

ALTER OPERATOR <> (vector, vector) SET (
    RESTRICT = neqsel, JOIN = neqjoinsel
);

ALTER OPERATOR <> (halfvec, halfvec) SET (
    RESTRICT = neqsel, JOIN = neqjoinsel
);

ALTER OPERATOR <> (sparsevec, sparsevec) SET (
    RESTRICT = neqsel, JOIN = neqjoinsel
);
