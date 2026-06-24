CREATE DATABASE IF NOT EXISTS chat CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
USE chat;

CREATE TABLE IF NOT EXISTS user (
  id INT PRIMARY KEY AUTO_INCREMENT,
  name VARCHAR(64),
  password VARCHAR(64),
  state VARCHAR(16)
);

CREATE TABLE IF NOT EXISTS friend (
  userid INT,
  friendid INT
);

CREATE TABLE IF NOT EXISTS allgroup (
  id INT PRIMARY KEY AUTO_INCREMENT,
  groupname VARCHAR(64),
  groupdesc VARCHAR(255)
);

CREATE TABLE IF NOT EXISTS groupuser (
  groupid INT,
  userid INT,
  grouprole VARCHAR(16)
);

CREATE TABLE IF NOT EXISTS offline_message (
  message_id BIGINT PRIMARY KEY AUTO_INCREMENT,
  from_id INT NOT NULL,
  to_id INT NOT NULL,
  message TEXT NOT NULL,
  status TINYINT DEFAULT 0,
  create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
