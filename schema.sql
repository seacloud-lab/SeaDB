CREATE TABLE IF NOT EXISTS seadb_users (
    `id` bigint AUTO_INCREMENT PRIMARY KEY,
    username  varchar(256) NOT NULL,
    password  varchar(256) NOT NULL,
    UNIQUE KEY `username`(`username`)
)ENGINE = InnoDB, COLLATE = utf8mb4_general_ci;

CREATE TABLE IF NOT EXISTS user_bases (
    `id` bigint AUTO_INCREMENT PRIMARY KEY,
    base_id char(36) NOT NULL,
    username  varchar(256) NOT NULL,
    UNIQUE KEY `base_id`(`base_id`),
    KEY `username`(`username`)
)ENGINE = InnoDB, COLLATE = utf8mb4_general_ci;

CREATE TABLE IF NOT EXISTS roles (
    `id` bigint AUTO_INCREMENT PRIMARY KEY,
    role char(36) NOT NULL,
    definition text,
    UNIQUE KEY `role`(`role`)
)ENGINE = InnoDB, COLLATE = utf8mb4_general_ci;

CREATE TABLE IF NOT EXISTS user_roles (
    `id` bigint AUTO_INCREMENT PRIMARY KEY,
    username varchar(256) NOT NULL,
    role char(36) NOT NULL,
    UNIQUE KEY `username_role` (`username`, `role`),
    KEY `username` (`username`),
    KEY `role` (`role`)
)ENGINE = InnoDB, COLLATE = utf8mb4_general_ci;


CREATE TABLE IF NOT EXISTS api_keys (
    `id` bigint AUTO_INCREMENT PRIMARY KEY,
    api_key varchar(256) NOT NULL,
    key_id VARCHAR(255) NOT NULL, 
    key_name VARCHAR(255) NOT NULL, 
    username varchar(256) NOT NULL,
    create_time bigint(20) DEFAULT NULL,
    expire_time bigint(20) DEFAULT NULL,
    role_descriptors text,
    UNIQUE KEY `key_id`(`key_id`),
    KEY `username`(`username`),
    KEY `expire_time`(`expire_time`)
)ENGINE = InnoDB, COLLATE = utf8mb4_general_ci;
