SELECT oprleft::regtype::text AS left_type,
	oprright::regtype::text AS right_type,
	oprrest,
	oprjoin
FROM pg_operator
WHERE oprname = '<>'
	AND oprleft = oprright
	AND oprleft IN ('vector'::regtype, 'halfvec'::regtype, 'sparsevec'::regtype)
ORDER BY oprleft::regtype::text;
