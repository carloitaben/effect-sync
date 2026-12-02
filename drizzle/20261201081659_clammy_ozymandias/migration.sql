CREATE TABLE `outfit_projection` (
	`characterId` text NOT NULL,
	`id` text NOT NULL,
	`name` text NOT NULL,
	CONSTRAINT `outfit_projection_pk` PRIMARY KEY(`characterId`, `id`),
	CONSTRAINT `fk_outfit_projection_characterId_characters_id_fk` FOREIGN KEY (`characterId`) REFERENCES `characters`(`id`)
);
