create table u1(
                   id1 bigint,
                   id2 bigint,
                   kind enum('z', 'm', 'a'),
                   name varchar(10),
                   primary key(id1)
) Engine=InnoDB;
