-- ============================================================================
-- ReCiter Database Tables - Version 2
-- ============================================================================
--
-- Changes from v1:
--   1. Added analysis_job_log table for progress tracking
--   2. Updated analysis_summary_person.facultyRank to VARCHAR(150) to accommodate longer titles
--   3. Added comments for clarity
--
-- ============================================================================

CREATE DATABASE IF NOT EXISTS `reciterdb` DEFAULT CHARACTER SET utf8mb4 DEFAULT COLLATE utf8mb4_unicode_ci;
USE `reciterdb`;

-- ============================================================================
-- Admin Tables
-- ============================================================================

CREATE TABLE IF NOT EXISTS `admin_departments` (
  `departmentID` int(11) NOT NULL AUTO_INCREMENT,
  `institutionalDepartmentCode` varchar(128) DEFAULT NULL,
  `departmentLabel` varchar(128) DEFAULT NULL,
  `source` varchar(128) DEFAULT NULL,
  `status` int(1) DEFAULT 1,
  `createTimestamp` timestamp NOT NULL DEFAULT '0000-00-00 00:00:00',
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`departmentID`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_users` (
  `userID` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `nameFirst` varchar(128) DEFAULT NULL,
  `nameMiddle` varchar(128) DEFAULT NULL,
  `nameLast` varchar(128) DEFAULT NULL,
  `email` varchar(128) DEFAULT NULL,
  `status` int(1) DEFAULT 1,
  `scope_person_types` JSON DEFAULT NULL,
  `scope_org_units` JSON DEFAULT NULL,
  `scope_institutions` JSON DEFAULT NULL,
  `proxy_person_ids` JSON DEFAULT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT '0000-00-00 00:00:00',
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`userID`),
  -- idx_personIdentifier is redundant next to the unique key below but is kept so a
  -- fresh install matches prod after v3.17, which adds the key and drops nothing.
  KEY `idx_personIdentifier` (`personIdentifier`) USING BTREE,
  UNIQUE KEY `uq_admin_users_personIdentifier` (`personIdentifier`),
  KEY `idx_email` (`email`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_feedback_log` (
  `feedbackID` int(11) NOT NULL AUTO_INCREMENT,
  `userID` int(11) DEFAULT NULL,
  `personIdentifier` varchar(20) DEFAULT NULL,
  `articleIdentifier` int(11) DEFAULT NULL,
  `feedback` varchar(11) DEFAULT NULL,
  `impersonatedByUserID` int(11) DEFAULT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT '0000-00-00 00:00:00',
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`feedbackID`),
  KEY `idx_userID` (`userID`) USING BTREE,
  KEY `idx_personIdentifier` (`personIdentifier`,`articleIdentifier`) USING BTREE,
  CONSTRAINT `admin_feedback_log_ibfk_1` FOREIGN KEY (`userID`) REFERENCES `admin_users` (`userID`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_notification_log` (
  `notificationID` int(11) NOT NULL AUTO_INCREMENT,
  `userID` int(11) DEFAULT NULL,
  `pmid` int(11) DEFAULT NULL,
  `articleScore` int(11) DEFAULT NULL,
  `email` varchar(128) DEFAULT NULL,
  `dateSent` datetime DEFAULT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT '0000-00-00 00:00:00',
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  `messageID` int(11) DEFAULT NULL,
  `notificationType` varchar(100) DEFAULT NULL,
  PRIMARY KEY (`notificationID`),
  KEY `admin_notification_log_ibfk_1` (`userID`),
  CONSTRAINT `admin_notification_log_ibfk_1` FOREIGN KEY (`userID`) REFERENCES `admin_users` (`userID`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_notification_preferences` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `userID` int(11) DEFAULT NULL,
  `minimumThreshold` int(11) DEFAULT NULL,
  `frequency` int(11) DEFAULT NULL,
  `accepted` int(1) DEFAULT 1,
  `status` int(1) DEFAULT 1,
  `createTimestamp` timestamp NOT NULL DEFAULT '0000-00-00 00:00:00',
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  `personIdentifier` varchar(100) DEFAULT NULL,
  `suggested` int(1) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `admin_notification_preferences_ibfk_1` (`userID`),
  CONSTRAINT `admin_notification_preferences_ibfk_1` FOREIGN KEY (`userID`) REFERENCES `admin_users` (`userID`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_roles` (
  `roleID` int(11) NOT NULL AUTO_INCREMENT,
  `roleLabel` varchar(128) DEFAULT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT '0000-00-00 00:00:00',
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`roleID`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Data-driven RBAC permission tables.
-- Mirror of ReCiter-Publication-Manager scripts/migrations/add-permission-tables.sql
-- (3-places rule). Seed data lives in setup/table_admin_permissions.sql.
CREATE TABLE IF NOT EXISTS `admin_permissions` (
  `permissionID` int(11) NOT NULL AUTO_INCREMENT,
  `permissionKey` varchar(128) NOT NULL,
  `label` varchar(255) NOT NULL,
  `description` text DEFAULT NULL,
  `category` varchar(64) NOT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT '0000-00-00 00:00:00',
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`permissionID`),
  UNIQUE KEY `uq_permissionKey` (`permissionKey`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_role_permissions` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `roleID` int(11) NOT NULL,
  `permissionID` int(11) NOT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT current_timestamp(),
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_role_permission` (`roleID`,`permissionID`),
  KEY `idx_roleID` (`roleID`),
  KEY `idx_permissionID` (`permissionID`),
  CONSTRAINT `fk_rp_role` FOREIGN KEY (`roleID`) REFERENCES `admin_roles` (`roleID`) ON DELETE CASCADE,
  CONSTRAINT `fk_rp_permission` FOREIGN KEY (`permissionID`) REFERENCES `admin_permissions` (`permissionID`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_permission_resources` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `permissionID` int(11) NOT NULL,
  `resourceType` varchar(32) NOT NULL,
  `resourceKey` varchar(128) NOT NULL,
  `displayOrder` int(11) NOT NULL DEFAULT 0,
  `icon` varchar(64) DEFAULT NULL,
  `label` varchar(255) NOT NULL,
  `route` varchar(255) DEFAULT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `idx_pr_permissionID` (`permissionID`),
  CONSTRAINT `fk_pr_permission` FOREIGN KEY (`permissionID`) REFERENCES `admin_permissions` (`permissionID`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_settings` (
  `viewName` varchar(200) NOT NULL,
  `viewAttributes` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL CHECK (json_valid(`viewAttributes`)),
  `viewLabel` varchar(200) DEFAULT NULL,
  PRIMARY KEY (`viewName`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_users_departments` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `userID` int(11) DEFAULT NULL,
  `departmentID` int(11) DEFAULT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT '0000-00-00 00:00:00',
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `admin_users_departments_ibfk_1` (`departmentID`),
  KEY `idx_userID` (`userID`) USING BTREE,
  CONSTRAINT `admin_users_departments_ibfk_1` FOREIGN KEY (`departmentID`) REFERENCES `admin_departments` (`departmentID`),
  CONSTRAINT `admin_users_departments_ibfk_2` FOREIGN KEY (`userID`) REFERENCES `admin_users` (`userID`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_users_roles` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `userID` int(11) DEFAULT NULL,
  `roleID` int(11) DEFAULT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT current_timestamp(),
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `admin_users_roles_ibfk_1` (`userID`),
  KEY `admin_users_roles_ibfk_2` (`roleID`),
  UNIQUE KEY `uq_admin_users_roles_user_role` (`userID`, `roleID`),
  CONSTRAINT `admin_users_roles_ibfk_1` FOREIGN KEY (`userID`) REFERENCES `admin_users` (`userID`),
  CONSTRAINT `admin_users_roles_ibfk_2` FOREIGN KEY (`roleID`) REFERENCES `admin_roles` (`roleID`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_users_temp` (
  `userID` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `nameFirst` varchar(128) DEFAULT NULL,
  `nameMiddle` varchar(128) DEFAULT NULL,
  `nameLast` varchar(128) DEFAULT NULL,
  `email` varchar(128) DEFAULT NULL,
  `title` varchar(300) DEFAULT NULL,
  `createTimestamp` timestamp NOT NULL DEFAULT '0000-00-00 00:00:00',
  `modifyTimestamp` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`userID`),
  KEY `idx_personIdentifier` (`personIdentifier`) USING BTREE,
  KEY `idx_email` (`email`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `admin_orcid` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(30) DEFAULT NULL,
  `orcid` varchar(128) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `admin_orcid_unique` (`personIdentifier`),
  KEY `idx_personIdentifier` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================================
-- Analysis Tables
-- ============================================================================

CREATE TABLE IF NOT EXISTS `altmetric` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `doi` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT NULL,
  `altmetric_jid` varchar(128) DEFAULT NULL,
  `context-all-count` int(11) DEFAULT NULL,
  `context-all-mean` float(10,4) DEFAULT NULL,
  `context-all-rank` int(11) DEFAULT NULL,
  `context-all-pct` int(11) DEFAULT NULL,
  `context-all-higher_than` int(11) DEFAULT NULL,
  `context-similar_age_3m-count` int(11) DEFAULT 0,
  `context-similar_age_3m-mean` float(10,4) DEFAULT 0.0000,
  `context-similar_age_3m-rank` int(11) DEFAULT 0,
  `context-similar_age_3m-pct` int(11) DEFAULT 0,
  `context-similar_age_3m-higher_than` int(11) DEFAULT 0,
  `altmetric_id` int(11) DEFAULT NULL,
  `cited_by_msm_count` int(11) DEFAULT NULL,
  `is_oa` varchar(12) DEFAULT NULL,
  `cited_by_posts_count` int(11) DEFAULT NULL,
  `cited_by_tweeters_count` int(11) DEFAULT NULL,
  `cited_by_feeds_count` int(11) DEFAULT NULL,
  `cited_by_fbwalls_count` int(11) DEFAULT NULL,
  `cited_by_rh_count` int(11) DEFAULT NULL,
  `cited_by_accounts_count` int(11) DEFAULT NULL,
  `last_updated` int(11) DEFAULT NULL,
  `score` float(10,4) DEFAULT NULL,
  `history-1y` float(10,4) DEFAULT NULL,
  `history-6m` float(10,4) DEFAULT NULL,
  `history-3m` float(10,4) DEFAULT NULL,
  `history-1m` float(10,4) DEFAULT NULL,
  `history-1w` float(10,4) DEFAULT NULL,
  `history-at` float(10,4) DEFAULT NULL,
  `added_on` int(11) DEFAULT NULL,
  `published_on` int(11) DEFAULT NULL,
  `readers-mendeley` int(11) DEFAULT NULL,
  `createTimestamp` timestamp NULL DEFAULT current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `y` (`doi`) USING BTREE,
  KEY `x` (`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_altmetric` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `doi` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT NULL,
  `altmetric_jid` varchar(128) DEFAULT NULL,
  `context-all-count` int(11) DEFAULT NULL,
  `context-all-mean` float(10,4) DEFAULT NULL,
  `context-all-rank` int(11) DEFAULT NULL,
  `context-all-pct` int(11) DEFAULT NULL,
  `context-all-higher_than` int(11) DEFAULT NULL,
  `context-similar_age_3m-count` int(11) DEFAULT 0,
  `context-similar_age_3m-mean` float(10,4) DEFAULT 0.0000,
  `context-similar_age_3m-rank` int(11) DEFAULT 0,
  `context-similar_age_3m-pct` int(11) DEFAULT 0,
  `context-similar_age_3m-higher_than` int(11) DEFAULT 0,
  `altmetric_id` int(11) DEFAULT NULL,
  `cited_by_msm_count` int(11) DEFAULT NULL,
  `is_oa` varchar(12) DEFAULT NULL,
  `cited_by_posts_count` int(11) DEFAULT NULL,
  `cited_by_tweeters_count` int(11) DEFAULT NULL,
  `cited_by_feeds_count` int(11) DEFAULT NULL,
  `cited_by_fbwalls_count` int(11) DEFAULT NULL,
  `cited_by_rh_count` int(11) DEFAULT NULL,
  `cited_by_accounts_count` int(11) DEFAULT NULL,
  `last_updated` int(11) DEFAULT NULL,
  `score` float(10,4) DEFAULT NULL,
  `history-1y` float(10,4) DEFAULT NULL,
  `history-6m` float(10,4) DEFAULT NULL,
  `history-3m` float(10,4) DEFAULT NULL,
  `history-1m` float(10,4) DEFAULT NULL,
  `history-1w` float(10,4) DEFAULT NULL,
  `history-at` float(10,4) DEFAULT NULL,
  `added_on` int(11) DEFAULT NULL,
  `published_on` int(11) DEFAULT NULL,
  `readers-mendeley` int(11) DEFAULT NULL,
  `createTimestamp` timestamp NULL DEFAULT current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `y` (`doi`) USING BTREE,
  KEY `x` (`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_nih` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `pmid` int(11) DEFAULT 0,
  `year` int(11) DEFAULT NULL,
  `is_research_article` varchar(11) DEFAULT NULL,
  `is_clinical` varchar(11) DEFAULT NULL,
  `relative_citation_ratio` float(6,2) DEFAULT NULL,
  `nih_percentile` float(5,2) DEFAULT NULL,
  `citation_count` int(11) DEFAULT NULL,
  `citations_per_year` float(7,3) DEFAULT NULL,
  `expected_citations_per_year` float(7,3) DEFAULT NULL,
  `field_citation_rate` float(7,3) DEFAULT NULL,
  `provisional` varchar(12) DEFAULT NULL,
  `doi` varchar(150) DEFAULT NULL,
  `human` float(4,2) DEFAULT NULL,
  `animal` float(4,2) DEFAULT NULL,
  `molecular_cellular` float(4,2) DEFAULT NULL,
  `apt` float(4,2) DEFAULT NULL,
  `x_coord` float(5,4) DEFAULT NULL,
  `y_coord` float(5,4) DEFAULT NULL,
  `has_percentile` tinyint DEFAULT NULL,  -- v3.11 (R1): 1 = iCite returned nih_percentile, 0 = null
  `has_rcr` tinyint DEFAULT NULL,         -- v3.11 (R1): 1 = iCite returned relative_citation_ratio, 0 = null
  PRIMARY KEY (`id`),
  UNIQUE KEY `idx_pmid` (`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_nih_cites` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `citing_pmid` int(11) DEFAULT 0,
  `cited_pmid` int(11) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `y` (`cited_pmid`) USING BTREE,
  KEY `x` (`citing_pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_nih_cites_clin` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `citing_pmid` int(11) DEFAULT 0,
  `cited_pmid` int(11) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `y` (`cited_pmid`) USING BTREE,
  KEY `x` (`citing_pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_override_author_position` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT NULL,
  `position` varchar(128) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_pmid` (`pmid`) USING BTREE,
  KEY `idx_personIdentifier` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_special_characters` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `specialCharacter` varchar(3) DEFAULT NULL,
  `RTFescape` varchar(10) DEFAULT NULL,
  `characterName` varchar(128) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_character` (`specialCharacter`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================================
-- Analysis Summary Tables (populated by nightly job)
-- ============================================================================

CREATE TABLE IF NOT EXISTS `analysis_summary_article` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `pmid` int(11) DEFAULT 0,
  `pmcid` varchar(128) DEFAULT NULL,
  `publicationDateDisplay` varchar(200) DEFAULT NULL,
  `publicationDateStandardized` varchar(128) DEFAULT NULL,
  `datePublicationAddedToEntrez` varchar(128) DEFAULT NULL,
  `datePublicationAddedToPMC` varchar(128) DEFAULT NULL,
  `articleTitle` varchar(1000) DEFAULT NULL,
  `articleTitleRTF` varchar(2000) DEFAULT NULL,
  `publicationTypeCanonical` varchar(128) DEFAULT NULL,
  `publicationTypeNIH` varchar(128) DEFAULT NULL,
  `journalTitleVerbose` varchar(500) DEFAULT NULL,
  `issn` varchar(128) DEFAULT NULL,
  `journalImpactScore1` float(6,3) DEFAULT NULL,
  `journalImpactScore2` float(6,3) DEFAULT NULL,
  `articleYear` int(11) DEFAULT 0,
  `doi` varchar(255) DEFAULT NULL,
  `volume` varchar(500) DEFAULT NULL,
  `issue` varchar(500) DEFAULT NULL,
  `pages` varchar(500) DEFAULT NULL,
  `citationCountScopus` int(11) DEFAULT NULL,
  `citationCountNIH` int(11) DEFAULT NULL,
  `percentileNIH` float(5,2) DEFAULT NULL,
  `relativeCitationRatioNIH` float(6,2) DEFAULT NULL,
  `provisionalNIH` tinyint DEFAULT NULL,           -- v3.11 (R2): iCite provisional 1/0
  `hasPercentileNIH` tinyint DEFAULT NULL,         -- v3.11 (R2): 1 = iCite percentile present
  `pctExact` decimal(5,2) DEFAULT NULL,            -- v3.11 (R2): exact percentile, NULL when missing
  `researchArticleV2` tinyint DEFAULT NULL,        -- v3.11 (R2): bibliometric v2 research article
  `ratedV2` tinyint DEFAULT NULL,                  -- v3.11 (R2): bibliometric v2 rated research article
  `recentV2` tinyint DEFAULT NULL,                 -- v3.11 (R2): bibliometric v2 too recent to rate
  `readersMendeley` int(11) DEFAULT NULL,
  `trendingPubsScore` float(7,2) DEFAULT NULL,
  `source_type` varchar(16) DEFAULT 'PUBMED',
  `article_id` varchar(96) DEFAULT NULL,
  `pubType` varchar(40) DEFAULT NULL,
  `pubTypeGroup` varchar(16) DEFAULT NULL,
  `pubTypeCounted` tinyint DEFAULT NULL,
  `pubDate` date DEFAULT NULL,
  `pubDatePrecision` enum('year','month','day') DEFAULT NULL,
  `dateAdded` date DEFAULT NULL,
  `publisher` varchar(255) DEFAULT NULL,
  `isbn` varchar(128) DEFAULT NULL,
  `editors` text DEFAULT NULL,
  `citationCountOpenAlex` int(11) DEFAULT NULL,
  `peerReviewed` tinyint DEFAULT NULL,
  `peerReviewedSource` enum('type-default','curator') DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `x` (`doi`) USING BTREE,
  KEY `z` (`pmid`) USING BTREE,
  KEY `w` (`issn`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- v3.7: raw source work type -> PM's 18-type taxonomy. Seeded by setup/seed_pub_type_map.sql
-- (generated from PM src/lib/pubTypes.ts by update/pub_type_map_seed.py).
CREATE TABLE IF NOT EXISTS `pub_type_map` (
  `source` varchar(16) NOT NULL,
  `source_type` varchar(64) NOT NULL,
  `pub_type` varchar(40) DEFAULT NULL,
  `pub_type_group` varchar(16) DEFAULT NULL,
  `counted` tinyint NOT NULL DEFAULT 1,
  PRIMARY KEY (`source`,`source_type`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_summary_author` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT 0,
  `authorRoleV2` enum('first','senior','middle','not_set') DEFAULT NULL,  -- v3.11 (R2)
  `soleAuthor` tinyint DEFAULT NULL,                                       -- v3.11 (R2)
  `authors` varchar(1000) DEFAULT NULL,
  `authorsRTF` varchar(1000) DEFAULT NULL,
  `authorPosition` varchar(20) DEFAULT NULL,
  `role` varchar(20) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `z` (`pmid`) USING BTREE,
  KEY `y` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_summary_author_list` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `pmid` int(11) DEFAULT 0,
  `authorLastName` varchar(200) DEFAULT NULL,
  `authorFirstName` varchar(200) DEFAULT NULL,
  `rank` int(11) DEFAULT NULL,
  `personIdentifier` varchar(128) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `z` (`pmid`) USING BTREE,
  KEY `y` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- NOTE: facultyRank increased from VARCHAR(25) to VARCHAR(150) to accommodate longer titles
CREATE TABLE IF NOT EXISTS `analysis_summary_person` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(20) DEFAULT NULL,
  `nameFirst` varchar(128) DEFAULT NULL,
  `nameMiddle` varchar(128) DEFAULT NULL,
  `nameLast` varchar(128) DEFAULT NULL,
  `facultyRank` varchar(150) DEFAULT NULL,
  `department` varchar(128) DEFAULT NULL,
  `hindexNIH` int(11) DEFAULT NULL,
  `h5indexNIH` int(11) DEFAULT NULL,
  `hindexScopus` int(11) DEFAULT NULL,
  `h5indexScopus` int(11) DEFAULT NULL,
  `countAll` int(11) DEFAULT 0,
  `countFirst` int(11) DEFAULT 0,
  `countSenior` int(11) DEFAULT 0,
  `top10PercentileAll` float(6,3) DEFAULT NULL,
  `top10RankAll` int(11) DEFAULT NULL,
  `top10DenominatorAll` int(11) DEFAULT NULL,
  `top5PercentileAll` float(7,3) DEFAULT NULL,
  `top5RankAll` int(11) DEFAULT NULL,
  `top5DenominatorAll` int(11) DEFAULT NULL,
  `top10PercentileFirst` float(6,3) DEFAULT NULL,
  `top10RankFirst` int(11) DEFAULT NULL,
  `top10DenominatorFirst` int(11) DEFAULT NULL,
  `top5PercentileFirst` float(7,3) DEFAULT NULL,
  `top5RankFirst` int(11) DEFAULT NULL,
  `top5DenominatorFirst` int(11) DEFAULT NULL,
  `top10PercentileSenior` float(6,3) DEFAULT NULL,
  `top10RankSenior` int(11) DEFAULT NULL,
  `top10DenominatorSenior` int(11) DEFAULT NULL,
  `top5PercentileSenior` float(7,3) DEFAULT NULL,
  `top5RankSenior` int(11) DEFAULT NULL,
  `top5DenominatorSenior` int(11) DEFAULT NULL,
  `top10PercentileFirstSenior` float(6,3) DEFAULT NULL,
  `top10RankFirstSenior` int(11) DEFAULT NULL,
  `top10DenominatorFirstSenior` int(11) DEFAULT NULL,
  `top5PercentileFirstSenior` float(7,3) DEFAULT NULL,
  `top5RankFirstSenior` int(11) DEFAULT NULL,
  `top5DenominatorFirstSenior` int(11) DEFAULT NULL,
  `hindexStatus` int(11) DEFAULT 0,
  PRIMARY KEY (`id`),
  KEY `idx_personIdentifier` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_summary_person_scope` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(20) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_personIdentifier` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Bibliometric report v2 cohort cells (v3.11, R2): see alter_analysis_summary_bibliometric_v2_v3.11.sql.
CREATE TABLE IF NOT EXISTS `analysis_summary_person_peer` (
  `personIdentifier` varchar(128) NOT NULL,
  `facultyRank` varchar(200) DEFAULT NULL,
  `cohortEligible` tinyint NOT NULL DEFAULT 0,
  `roleSet` enum('any','first_or_senior','first','senior') NOT NULL,
  `topN` tinyint NOT NULL,
  `ratedCount` int(11) NOT NULL DEFAULT 0,
  `recentCount` int(11) NOT NULL DEFAULT 0,
  `avgTop` decimal(6,3) DEFAULT NULL,
  `cohortRank` int(11) DEFAULT NULL,
  `cohortM` int(11) DEFAULT NULL,
  `runDate` date NOT NULL,
  `iciteLoadedAt` datetime DEFAULT NULL,
  PRIMARY KEY (`personIdentifier`, `roleSet`, `topN`),
  KEY `idx_peer_cohort` (`facultyRank`, `roleSet`, `topN`, `avgTop`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================================
-- NEW: Job Logging Table for progress tracking
-- ============================================================================

CREATE TABLE IF NOT EXISTS `analysis_job_log` (
  `id` INT AUTO_INCREMENT PRIMARY KEY,
  `job_id` VARCHAR(50),
  `step` VARCHAR(100),
  `substep` VARCHAR(200),
  `status` VARCHAR(20),
  `rows_affected` INT,
  `message` VARCHAR(500),
  `created_at` TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  KEY `idx_job_id` (`job_id`) USING BTREE,
  KEY `idx_created_at` (`created_at`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================================
-- Analysis Temp Tables (used during processing)
-- ============================================================================

CREATE TABLE IF NOT EXISTS `analysis_temp_article` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `pmid` int(11) DEFAULT NULL,
  `position` varchar(20) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `personIdentifier` (`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_temp_equalcontrib` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(30) DEFAULT NULL,
  `pmid` int(11) DEFAULT NULL,
  `rank` int(11) DEFAULT NULL,
  `maxRank` int(11) DEFAULT NULL,
  `targetAuthor` int(11) DEFAULT NULL,
  `equalContribAll` varchar(500) DEFAULT NULL,
  `authorPositionEqualContrib` varchar(20) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `personIdentifier` (`personIdentifier`) USING BTREE,
  KEY `pmid` (`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_temp_hindex` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `citation_count` int(11) DEFAULT 0,
  PRIMARY KEY (`id`),
  KEY `personIdentifier` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_temp_output_article` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `pmid` int(11) DEFAULT NULL,
  `authors` varchar(500) DEFAULT NULL,
  `authorsRTF` varchar(500) DEFAULT NULL,
  `specialCharacterFixNeeded` int(11) DEFAULT 0,
  PRIMARY KEY (`id`),
  KEY `pmid` (`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_temp_output_author` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(50) DEFAULT '0',
  `pmid` int(11) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `pmid` (`pmid`) USING BTREE,
  KEY `personIdentifier` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `analysis_temp_output_table_cell` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(50) DEFAULT '0',
  `tableCell` longblob DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `pmid` (`tableCell`(3072)) USING BTREE,
  KEY `personIdentifier` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================================
-- Journal Tables
-- ============================================================================

CREATE TABLE IF NOT EXISTS `journal_impact_alternative` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `journalTitle` varchar(200) DEFAULT NULL,
  `issn` varchar(12) DEFAULT NULL,
  `eissn` varchar(12) DEFAULT NULL,
  `impactScore1` float(7,3) DEFAULT NULL,
  `impactScore2` float(6,5) DEFAULT NULL,
  `rank` int(11) DEFAULT NULL,
  `cites` int(11) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_EISSN` (`eissn`) USING BTREE,
  KEY `idx_FullJournalTitle` (`journalTitle`) USING BTREE,
  KEY `idx_issn` (`issn`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `journal_impact_scimago` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `sourceID` varchar(128) DEFAULT NULL,
  `rank` int(11) DEFAULT NULL,
  `title` varchar(1000) DEFAULT NULL,
  `issn` varchar(128) DEFAULT NULL,
  `issn1` varchar(12) DEFAULT NULL,
  `issn2` varchar(12) DEFAULT NULL,
  `issn3` varchar(12) DEFAULT NULL,
  `sjr` float(8,5) DEFAULT NULL,
  `sjrBestQuartlie` varchar(10) DEFAULT NULL,
  `type` varchar(30) DEFAULT NULL,
  `hindex` int(11) DEFAULT NULL,
  `totalDocs` int(11) DEFAULT NULL,
  `totalDocs3Years` int(11) DEFAULT NULL,
  `citableDocs3Years` int(11) DEFAULT NULL,
  `totalRefs` int(11) DEFAULT NULL,
  `totalCites3Years` int(11) DEFAULT NULL,
  `citesPerDoc2Years` float(6,2) DEFAULT NULL,
  `refPerDoc` float(6,2) DEFAULT NULL,
  `country` varchar(128) DEFAULT NULL,
  `region` varchar(128) DEFAULT NULL,
  `publisher` varchar(400) DEFAULT NULL,
  `coverage` varchar(400) DEFAULT NULL,
  `categories` varchar(1000) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `index1` (`issn1`),
  KEY `index2` (`issn2`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `journal_nlm` (
  `nlmabbreviation` varchar(200) DEFAULT NULL,
  `nlmfulltitle` varchar(300) DEFAULT NULL,
  `nlmissn` varchar(9) DEFAULT NULL,
  `nlmeissn` varchar(9) DEFAULT NULL,
  `nlmisoabbreviation` varchar(100) DEFAULT NULL,
  `nlmcatalog` varchar(12) NOT NULL DEFAULT '0',
  PRIMARY KEY (`nlmcatalog`),
  KEY `nlm` (`nlmissn`) USING BTREE,
  KEY `idx_nlmeissn` (`nlmeissn`) USING BTREE,
  KEY `idx_nlmfulltitle` (`nlmfulltitle`) USING BTREE,
  KEY `idx_nlmabbreviation` (`nlmabbreviation`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `journal_science_metrix` (
  `smsid` int(11) NOT NULL DEFAULT 0,
  `publication_name` varchar(500) DEFAULT NULL,
  `issn` varchar(25) DEFAULT NULL,
  `issncut` varchar(25) DEFAULT NULL,
  `eissn` varchar(25) DEFAULT NULL,
  `domain` varchar(100) DEFAULT NULL,
  `field` varchar(100) DEFAULT NULL,
  `subfield` varchar(100) DEFAULT NULL,
  `subfield_id` int(10) DEFAULT NULL,
  `nlmabbreviation` varchar(300) DEFAULT NULL,
  PRIMARY KEY (`smsid`),
  KEY `scopus_document_pk` (`smsid`) USING BTREE,
  KEY `issn` (`issn`,`eissn`) USING BTREE,
  KEY `sdhfkjsdjfh` (`subfield`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Inferred venue categories for containers with no ISSN (v3.14): see alter_venue_fit_v3.14.sql.
CREATE TABLE IF NOT EXISTS `venue_subfield_inferred` (
  `venue_key`   VARCHAR(512) NOT NULL,
  `title`       VARCHAR(512) NOT NULL,
  `subfield`    VARCHAR(128) NOT NULL,
  `model`       VARCHAR(64)  NOT NULL,
  `inferred_at` DATETIME     NOT NULL,
  PRIMARY KEY (`venue_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================================
-- Person Tables
-- ============================================================================

CREATE TABLE IF NOT EXISTS `person` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) NOT NULL,
  `firstName` varchar(128) DEFAULT NULL,
  `middleName` varchar(128) DEFAULT NULL,
  `lastName` varchar(128) DEFAULT NULL,
  `title` varchar(200) DEFAULT NULL,
  `primaryEmail` varchar(200) DEFAULT NULL,
  `primaryOrganizationalUnit` varchar(200) DEFAULT NULL,
  `primaryInstitution` varchar(200) DEFAULT NULL,
  `dateAdded` varchar(200) DEFAULT NULL,
  `dateUpdated` varchar(128) DEFAULT NULL,
  `precision` float DEFAULT 0,
  `recall` float DEFAULT 0,
  `countSuggestedArticles` int(11) DEFAULT 0,
  `countPendingArticles` int(11) DEFAULT 0,
  `overallAccuracy` float DEFAULT 0,
  `mode` varchar(128) DEFAULT NULL,
  PRIMARY KEY (`id`,`personIdentifier`),
  KEY `id` (`id`),
  KEY `idx_primaryOrganizationalUnit` (`primaryOrganizationalUnit`) USING BTREE,
  KEY `person_personIdentifier_IDX` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `person_article` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT 0,
  `authorshipLikelihoodScore` float DEFAULT NULL,
  `pmcid` varchar(20) DEFAULT NULL,
  `userAssertion` varchar(128) DEFAULT NULL,
  `publicationDateDisplay` varchar(200) DEFAULT NULL,
  `publicationDateStandardized` varchar(128) DEFAULT NULL,
  `publicationTypeCanonical` varchar(128) DEFAULT NULL,
  `scopusDocID` varchar(128) DEFAULT NULL,
  `journalTitleVerbose` varchar(2000) DEFAULT NULL,
  `articleTitle` varchar(5000) DEFAULT '''NULL''',
  `articleAuthorNameFirstName` varchar(128) DEFAULT '''NULL''',
  `articleAuthorNameLastName` varchar(128) DEFAULT '''NULL''',
  `institutionalAuthorNameFirstName` varchar(128) DEFAULT '''NULL''',
  `institutionalAuthorNameMiddleName` varchar(128) DEFAULT '''NULL''',
  `institutionalAuthorNameLastName` varchar(128) DEFAULT '''NULL''',
  `nameMatchFirstScore` float DEFAULT 0,
  `nameMatchFirstType` varchar(128) DEFAULT NULL,
  `nameMatchMiddleScore` float DEFAULT 0,
  `nameMatchMiddleType` varchar(128) DEFAULT NULL,
  `nameMatchLastScore` float DEFAULT 0,
  `nameMatchLastType` varchar(128) DEFAULT NULL,
  `nameMatchModifierScore` float DEFAULT 0,
  `nameScoreTotal` float DEFAULT 0,
  `emailMatch` varchar(128) DEFAULT NULL,
  `emailMatchScore` float DEFAULT NULL,
  `journalSubfieldScienceMetrixLabel` varchar(128) DEFAULT NULL,
  `journalSubfieldScienceMetrixID` varchar(128) DEFAULT NULL,
  `journalSubfieldDepartment` varchar(128) DEFAULT NULL,
  `journalSubfieldScore` float DEFAULT 0,
  `relationshipEvidenceTotalScore` float DEFAULT 0,
  `relationshipMinimumTotalScore` float DEFAULT 0,
  `relationshipNonMatchCount` int(11) DEFAULT 0,
  `relationshipNonMatchScore` float DEFAULT 0,
  `articleYear` int(11) DEFAULT 0,
  `identityBachelorYear` varchar(128) DEFAULT NULL,
  `discrepancyDegreeYearBachelor` int(11) DEFAULT 0,
  `discrepancyDegreeYearBachelorScore` float DEFAULT 0,
  `identityDoctoralYear` varchar(128) DEFAULT NULL,
  `discrepancyDegreeYearDoctoral` int(11) DEFAULT 0,
  `discrepancyDegreeYearDoctoralScore` float DEFAULT 0,
  `genderScoreArticle` float DEFAULT 0,
  `genderScoreIdentity` float DEFAULT 0,
  `genderScoreIdentityArticleDiscrepancy` float DEFAULT 0,
  `personType` varchar(128) DEFAULT NULL,
  `personTypeScore` float DEFAULT NULL,
  `countArticlesRetrieved` int(11) DEFAULT 0,
  `articleCountScore` float DEFAULT 0,
  `targetAuthorInstitutionalAffiliationArticlePubmedLabel` text DEFAULT NULL,
  `pubmedTargetAuthorInstitutionalAffiliationMatchTypeScore` float DEFAULT NULL,
  `scopusNonTargetAuthorInstitutionalAffiliationSource` varchar(128) DEFAULT NULL,
  `scopusNonTargetAuthorInstitutionalAffiliationScore` float DEFAULT 0,
  `datePublicationAddedToEntrez` varchar(128) DEFAULT NULL,
  `datePublicationAddedToPMC` varchar(128) DEFAULT NULL,
  `doi` varchar(128) DEFAULT NULL,
  `issn` varchar(128) DEFAULT NULL,
  `issue` varchar(500) DEFAULT NULL,
  `journalTitleISOabbreviation` varchar(128) DEFAULT NULL,
  `pages` varchar(500) DEFAULT NULL,
  `timesCited` int(11) DEFAULT NULL,
  `volume` varchar(500) DEFAULT NULL,
  `feedbackScoreCites` float DEFAULT NULL,
  `feedbackScoreCoAuthorName` float DEFAULT NULL,
  `feedbackScoreEmail` float DEFAULT NULL,
  `feedbackScoreInstitution` float DEFAULT NULL,
  `feedbackScoreJournal` float DEFAULT NULL,
  `feedbackScoreJournalSubField` float DEFAULT NULL,
  `feedbackScoreKeyword` float DEFAULT NULL,
  `feedbackScoreOrcid` float DEFAULT NULL,
  `feedbackScoreOrcidCoAuthor` float DEFAULT NULL,
  `feedbackScoreOrganization` float DEFAULT NULL,
  `feedbackScoreTargetAuthorName` float DEFAULT NULL,
  `feedbackScoreYear` float DEFAULT NULL,
  `feedbackScoreTextSimilarity` float DEFAULT NULL,
  `feedbackScoreJournalTitleSimilarity` float DEFAULT NULL,
  `feedbackScoreBibliographicCoupling` float DEFAULT NULL,
  `totalArticleScoreStandardized` int(11) DEFAULT NULL,
  `totalArticleScoreNonStandardized` float DEFAULT NULL,
  `targetAuthorCount` int(11) DEFAULT NULL,
  `targetAuthorCountPenalty` float(7,4) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_issn` (`issn`) USING BTREE,
  KEY `idx_scopusDocID` (`scopusDocID`) USING BTREE,
  KEY `idx_doi` (`doi`) USING BTREE,
  KEY `idx_pmid` (`pmid`) USING BTREE,
  KEY `personIdentifier` (`personIdentifier`,`pmid`) USING BTREE,
  KEY `ix_assertion_score` (`userAssertion`,`authorshipLikelihoodScore`,`personIdentifier`) USING BTREE
) ENGINE=InnoDB AUTO_INCREMENT=1852332 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci

CREATE TABLE IF NOT EXISTS `person_article_author` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT 0,
  `authorFirstName` varchar(128) DEFAULT '''NULL''',
  `authorLastName` varchar(150) DEFAULT '''NULL''',
  `targetAuthor` varchar(128) DEFAULT '''NULL''',
  `rank` int(11) DEFAULT 0,
  `orcid` varchar(50) DEFAULT NULL,
  `equalContrib` varchar(12) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `personIdentifier` (`personIdentifier`,`pmid`) USING BTREE,
  KEY `ix_pmid_rank` (`pmid`,`rank`,`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `person_article_department` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT 0,
  `identityOrganizationalUnit` varchar(128) DEFAULT NULL,
  `articleAffiliation` varchar(10000) DEFAULT NULL,
  `organizationalUnitType` varchar(128) DEFAULT NULL,
  `organizationalUnitMatchingScore` float DEFAULT 0,
  `organizationalUnitModifier` varchar(128) DEFAULT NULL,
  `organizationalUnitModifierScore` float DEFAULT 0,
  PRIMARY KEY (`id`),
  KEY `personIdentifier` (`personIdentifier`,`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `person_article_grant` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT 0,
  `articleGrant` varchar(128) DEFAULT NULL,
  `grantMatchScore` float DEFAULT 0,
  `institutionGrant` varchar(128) DEFAULT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `person_article_keyword` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT 0,
  `keyword` varchar(128) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `sdfsdfsdf` (`personIdentifier`,`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `person_article_relationship` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT 0,
  `relationshipNameArticleFirstName` varchar(128) DEFAULT '''NULL''',
  `relationshipNameArticleLastName` varchar(128) DEFAULT '''NULL''',
  `relationshipNameIdentityFirstName` varchar(128) DEFAULT '''NULL''',
  `relationshipNameIdentityLastName` varchar(128) DEFAULT '''NULL''',
  `relationshipType` varchar(128) DEFAULT NULL,
  `relationshipMatchType` varchar(128) DEFAULT NULL,
  `relationshipMatchingScore` float DEFAULT 0,
  `relationshipVerboseMatchModifierScore` float DEFAULT 0,
  `relationshipMatchModifierMentor` float DEFAULT NULL,
  `relationshipMatchModifierMentorSeniorAuthor` float DEFAULT NULL,
  `relationshipMatchModifierManager` float DEFAULT NULL,
  `relationshipMatchModifierManagerSeniorAuthor` float DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `personIdentifier` (`personIdentifier`,`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `person_article_scopus_non_target_author_affiliation` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT NULL,
  `nonTargetAuthorInstitutionLabel` varchar(128) DEFAULT NULL,
  `nonTargetAuthorInstitutionID` varchar(128) DEFAULT NULL,
  `nonTargetAuthorInstitutionCount` int(11) DEFAULT 0,
  PRIMARY KEY (`id`),
  KEY `personIdentifier` (`personIdentifier`,`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `person_article_scopus_target_author_affiliation` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `pmid` int(11) DEFAULT 0,
  `targetAuthorInstitutionalAffiliationSource` varchar(128) DEFAULT NULL,
  `scopusTargetAuthorInstitutionalAffiliationIdentity` varchar(128) DEFAULT NULL,
  `targetAuthorInstitutionalAffiliationArticleScopusLabel` varchar(2000) DEFAULT '''NULL''',
  `targetAuthorInstitutionalAffiliationArticleScopusAffiliationId` varchar(128) DEFAULT NULL,
  `targetAuthorInstitutionalAffiliationMatchType` varchar(128) DEFAULT NULL,
  `targetAuthorInstitutionalAffiliationMatchTypeScore` float DEFAULT 0,
  PRIMARY KEY (`id`),
  KEY `personIdentifier` (`personIdentifier`,`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `person_person_type` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `personType` varchar(128) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_personIdentifier` (`personIdentifier`) USING BTREE,
  KEY `idx_personType` (`personType`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================================
-- Reporting Tables
-- ============================================================================

CREATE TABLE IF NOT EXISTS `reporting_abstracts` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `pmid` int(11) DEFAULT NULL,
  `abstract` blob DEFAULT NULL,
  `abstractVarchar` varchar(15000) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `idx_pmid` (`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- External-source abstracts (v3.3): see table_reporting_external_abstracts_v3.3.sql.
CREATE TABLE IF NOT EXISTS `reporting_external_abstracts` (
  `article_id`   VARCHAR(96)  NOT NULL,
  `abstract`     TEXT         NULL,
  `abstract_len` INT          NULL,
  `source`       VARCHAR(16)  NOT NULL,
  `fetched_at`   DATETIME     NOT NULL,
  PRIMARY KEY (`article_id`),
  KEY `idx_rea_fetched_at` (`fetched_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- External-article enrichment (v3.9): see table_article_enrichment_v3.9.sql.
CREATE TABLE IF NOT EXISTS `article_enrichment` (
  `article_id`              VARCHAR(96)  NOT NULL,
  `doi`                     VARCHAR(255) NULL,
  `issn`                    VARCHAR(9)   NULL,
  `eissn`                   VARCHAR(9)   NULL,
  `volume`                  VARCHAR(100) NULL,
  `issue`                   VARCHAR(100) NULL,
  `pages`                   VARCHAR(100) NULL,
  `openalex_id`             VARCHAR(20)  NULL,
  `openalex_created`        DATE         NULL,
  `citation_count_scopus`   INT          NULL,
  `citation_count_openalex` INT          NULL,
  `pmcid`                   VARCHAR(20)  NULL,
  `scopus_fetched_at`       DATETIME     NULL,
  `openalex_fetched_at`     DATETIME     NULL,
  `idconv_fetched_at`       DATETIME     NULL,
  PRIMARY KEY (`article_id`),
  KEY `idx_ae_scopus_fetched` (`scopus_fetched_at`),
  KEY `idx_ae_openalex_fetched` (`openalex_fetched_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Research-security collection and watch-list matches (v3.13): see
-- table_research_security_v3.13.sql. Durable, never in the truncate/swap lists.
CREATE TABLE IF NOT EXISTS `article_author_affiliation` (
  `article_id`  VARCHAR(96)  NOT NULL,            -- pmid as a string, or SCOPUS:/OPENALEX:/CROSSREF:/DOI: id
  `rank`        INT          NOT NULL,            -- 1-based position in the byline
  `seq`         SMALLINT     NOT NULL DEFAULT 0,  -- 0-based: an author can list several affiliations
  `author_name` VARCHAR(255) NULL,                -- "Fore Last", or the collective name
  `affiliation` TEXT         NULL,                -- as supplied by the source
  `source`      VARCHAR(16)  NOT NULL,            -- dynamodb / efetch / openalex
  `fetched_at`  DATETIME     NOT NULL,
  PRIMARY KEY (`article_id`, `rank`, `seq`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `article_funder` (
  `article_id` VARCHAR(96)  NOT NULL,
  `seq`        SMALLINT     NOT NULL,             -- 0-based position in the grant list
  `agency`     VARCHAR(500) NULL,
  `grant_id`   VARCHAR(255) NULL,
  `country`    VARCHAR(100) NULL,
  `source`     VARCHAR(16)  NOT NULL,             -- dynamodb / efetch / openalex
  PRIMARY KEY (`article_id`, `seq`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `article_affiliation_state` (
  `article_id`     VARCHAR(96) NOT NULL,
  `source`         VARCHAR(16) NOT NULL,          -- dynamodb / efetch / openalex / none (not retrievable)
  `n_authors`      INT         NOT NULL DEFAULT 0,  -- all authors, with or without affiliation text
  `n_affiliations` INT         NOT NULL DEFAULT 0,  -- rows written to article_author_affiliation
  `n_funders`      INT         NOT NULL DEFAULT 0,  -- rows written to article_funder
  `fetched_at`     DATETIME    NOT NULL,          -- the last attempt
  `attempts`       SMALLINT    NOT NULL DEFAULT 1,  -- a 'none' row is tried again, a few times
  PRIMARY KEY (`article_id`),
  KEY `idx_aas_source` (`source`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `watchlist_match` (
  `article_id`            VARCHAR(96)  NOT NULL,
  `list_code`             VARCHAR(40)  NOT NULL,  -- house-1286-nominations / usual-suspects / country-of-concern / country-additional
  `category`              VARCHAR(64)  NOT NULL,
  `list_no`               INT          NULL,      -- number on the source list, where it has one
  `entity`                VARCHAR(160) NOT NULL,
  `rank`                  INT          NOT NULL,  -- the matched author's position in the byline
  `author_name`           VARCHAR(255) NULL,
  `affiliation`           TEXT         NULL,      -- the exact string that matched
  `is_institution_author` TINYINT(1)   NOT NULL DEFAULT 0,  -- approximate, see the migration header
  PRIMARY KEY (`article_id`, `list_code`, `entity`, `rank`),
  KEY `idx_wm_list_entity` (`list_code`, `entity`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `watchlist_funding_flag` (
  `article_id` VARCHAR(96)  NOT NULL,
  `program`    VARCHAR(160) NOT NULL,
  `agency`     VARCHAR(500) NULL,                 -- the first grant on the article that flagged the program
  `grant_id`   VARCHAR(255) NULL,
  PRIMARY KEY (`article_id`, `program`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `reporting_ad_hoc_feature_generator_execution` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `frequency` varchar(128) DEFAULT NULL,
  `type` varchar(128) DEFAULT NULL,
  `createdAt` timestamp NOT NULL DEFAULT current_timestamp(),
  `updatedAt` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `idx_personIdentifier` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `reporting_ad_hoc_identity_creation` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `personIdentifier` varchar(128) DEFAULT NULL,
  `inPersonTable` varchar(128) DEFAULT NULL,
  `type` varchar(128) DEFAULT NULL,
  `firstName` varchar(128) DEFAULT NULL,
  `middleName` varchar(128) DEFAULT NULL,
  `lastName` varchar(128) DEFAULT NULL,
  `title` varchar(128) DEFAULT NULL,
  `primaryEmail` varchar(128) DEFAULT NULL,
  `email1` varchar(128) DEFAULT NULL,
  `email2` varchar(128) DEFAULT NULL,
  `degreeYearTerminal` varchar(128) DEFAULT NULL,
  `orgUnitLabel1` varchar(128) DEFAULT NULL,
  `orgUnitType1` varchar(128) DEFAULT NULL,
  `orgUnitLabel2` varchar(128) DEFAULT NULL,
  `orgUnitType2` varchar(128) DEFAULT NULL,
  `primaryOrganizationalUnit` varchar(128) DEFAULT NULL,
  `primaryInstitution` varchar(128) DEFAULT NULL,
  `institution1` varchar(128) DEFAULT NULL,
  `institution2` varchar(128) DEFAULT NULL,
  `institution3` varchar(128) DEFAULT NULL,
  `institution4` varchar(128) DEFAULT NULL,
  `institution5` varchar(128) DEFAULT NULL,
  `relationshipFirstName1` varchar(128) DEFAULT NULL,
  `relationshipLastName1` varchar(128) DEFAULT NULL,
  `relationshipPersonID1` varchar(128) DEFAULT NULL,
  `relationshipType1` varchar(128) DEFAULT NULL,
  `relationshipFirstName2` varchar(128) DEFAULT NULL,
  `relationshipLastName2` varchar(128) DEFAULT NULL,
  `relationshipPersonID2` varchar(128) DEFAULT NULL,
  `relationshipType2` varchar(128) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_personIdentifier` (`personIdentifier`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `reporting_conflicts` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `pmid` int(11) DEFAULT NULL,
  `conflictStatement` blob DEFAULT NULL,
  `conflictsVarchar` varchar(15000) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_pmid` (`pmid`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
