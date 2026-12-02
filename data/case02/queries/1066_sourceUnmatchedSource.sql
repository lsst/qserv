-- Similar to 1065, but this time with a child instead of director.
-- pragma sortresult
SELECT s.sourceId, o.objectId, t.sourceId
FROM Source s LEFT JOIN Source t ON s.objectId=t.objectId AND t.sourceId<0, Object o
WHERE scisql_angSep(s.raObject,s.declObject,o.ra_PS,o.decl_PS)<0.005
  AND s.sourceId >= 9100000000000001;
