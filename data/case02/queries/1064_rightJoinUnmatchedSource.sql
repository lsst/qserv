-- Check that RIGHT JOIN still returns Object rows when no Source rows match
-- (s.sourceId<0 deliberately produces no matches).
-- pragma sortresult
SELECT a.objectId, b.objectId, s.sourceId
FROM Source s RIGHT JOIN Object a ON a.objectId=s.objectId AND s.sourceId<0, Object b
WHERE scisql_angSep(a.ra_PS,a.decl_PS,b.ra_PS,b.decl_PS)<0.005
  AND a.objectId >= 9000000000000001;
