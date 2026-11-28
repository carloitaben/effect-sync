CREATE TABLE `character_access` (
	`characterId` text NOT NULL,
	`userId` text NOT NULL,
	`role` text NOT NULL,
	CONSTRAINT `character_access_pk` PRIMARY KEY(`characterId`, `userId`),
	CONSTRAINT `fk_character_access_characterId_characters_id_fk` FOREIGN KEY (`characterId`) REFERENCES `characters`(`id`),
	CONSTRAINT `fk_character_access_userId_users_id_fk` FOREIGN KEY (`userId`) REFERENCES `users`(`id`)
);
--> statement-breakpoint
CREATE TABLE `character_projection` (
	`id` text PRIMARY KEY,
	`name` text NOT NULL,
	`species` text NOT NULL,
	`status` text NOT NULL,
	`isArchived` integer NOT NULL,
	CONSTRAINT `fk_character_projection_id_characters_id_fk` FOREIGN KEY (`id`) REFERENCES `characters`(`id`)
);
--> statement-breakpoint
CREATE TABLE `characters` (
	`id` text PRIMARY KEY
);
--> statement-breakpoint
CREATE TABLE `identities` (
	`publicKey` text PRIMARY KEY,
	`userId` text NOT NULL,
	`signingPublicKey` text NOT NULL,
	`createdAt` integer NOT NULL,
	CONSTRAINT `fk_identities_userId_users_id_fk` FOREIGN KEY (`userId`) REFERENCES `users`(`id`)
);
--> statement-breakpoint
CREATE TABLE `sync_rejections` (
	`publicKey` text NOT NULL,
	`storeId` text NOT NULL,
	`userId` text,
	`entryCount` integer NOT NULL,
	`reason` text NOT NULL,
	`attempts` integer NOT NULL,
	`firstAt` integer NOT NULL,
	`lastAt` integer NOT NULL,
	CONSTRAINT `sync_rejections_pk` PRIMARY KEY(`publicKey`, `storeId`)
);
--> statement-breakpoint
CREATE TABLE `users` (
	`id` text PRIMARY KEY,
	`name` text NOT NULL
);
