-- Chunk confinement with scisql_angSep.
-- pragma sortresult
SELECT a.objectId, b.objectId FROM Object a, Object b
WHERE scisql_angSep(a.ra_PS, a.decl_PS, b.ra_PS, b.decl_PS) < 0.005
  AND b.objectId = 9000000000000001;
