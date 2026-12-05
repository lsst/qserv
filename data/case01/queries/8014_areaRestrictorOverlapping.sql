-- Tests two area restrictors at once with spatial overlap.
-- pragma sortresult
SELECT COUNT(*) AS n
FROM Object
WHERE scisql_s2PtInBox(ra_PS, decl_PS, 0.1, -6, 4, 6) = 1 -- noQserv
AND scisql_s2PtInBox(ra_PS, decl_PS, 0.2, -5.9, 3.9, 5.9) = 1 -- noQserv
-- withQserv WHERE qserv_areaspec_box(0.1, -6, 4, 6)
-- withQserv AND qserv_areaspec_box(0.2, -5.9, 3.9, 5.9)
