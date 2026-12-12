-- Similar to 8016 but with a RIGHT JOIN
-- pragma sortresult
SELECT o.objectId, s.sourceId
FROM Source s RIGHT JOIN Object o ON o.objectId = s.objectId
WHERE scisql_s2PtInBox(o.ra_PS, o.decl_PS, 0.1, -6, 4, 6) = 1 -- noQserv
-- withQserv WHERE qserv_areaspec_box(0.1, -6, 4, 6)
AND s.sourceId IS NULL
