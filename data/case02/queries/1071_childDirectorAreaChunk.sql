-- Similar to 1071 but tests spatial area dilation.
-- pragma sortresult
SELECT s.sourceId, o.objectId FROM Object o, Source s
WHERE scisql_angSep(s.raObject, s.declObject, o.ra_PS, o.decl_PS) < 0.005
  AND o.objectId = 9000000000000003
  AND scisql_s2PtInCircle(o.ra_PS, o.decl_PS, 2.129, 3.26514, 0.0005) = 1;
