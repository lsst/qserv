DELETE FROM mysql.db WHERE User='qsmaster';

GRANT SELECT ON `%`.* TO 'qsmaster'@'localhost';
GRANT SELECT ON `%`.* TO 'qsmaster'@'%';

GRANT ALL ON `q\_memoryLockDb`.* TO 'qsmaster'@'localhost';
GRANT ALL ON `q\_memoryLockDb`.* TO 'qsmaster'@'%';

GRANT ALL ON `Subchunks\_%`.* TO 'qsmaster'@'localhost';
GRANT ALL ON `Subchunks\_%`.* TO 'qsmaster'@'%';


GRANT ALL ON `qservw_worker`.* TO 'qsmaster'@'localhost';
GRANT ALL ON `qservw_worker`.* TO 'qsmaster'@'%';

FLUSH PRIVILEGES;
