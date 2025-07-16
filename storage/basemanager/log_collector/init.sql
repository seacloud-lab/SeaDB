CREATE TABLE IF NOT EXISTS `dtable_db_op_log`  (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `base_id` varchar(32) NOT NULL,
  `op_type` varchar(20) NOT NULL,
  `op_time` bigint NOT NULL,
  `operation` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `author` varchar(255) NOT NULL,
  PRIMARY KEY (`id`),
  KEY `dtable_db_op_log_base_id` (`base_id`),
  KEY `dtable_db_op_log_op_time` (`op_time`)
) ENGINE=InnoDB DEFAULT CHARSET = utf8mb3;

ALTER TABLE `dtable_db_op_log` CHANGE  `operation` `operation` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL;