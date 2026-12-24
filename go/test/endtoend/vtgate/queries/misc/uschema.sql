create table unsharded(
    id1 bigint,
    id2 bigint,
    key(id1)
) Engine=InnoDB;

create table join_22452_parent (
    id bigint primary key,
    code bigint not null unique
) Engine=InnoDB;

create table join_22452_child (
    id bigint primary key,
    parent_code bigint not null,
    foreign key (parent_code) references join_22452_parent(code) on update cascade
) Engine=InnoDB;

create table join_22452_middle (
    parent_id bigint primary key,
    edge_id bigint not null
) Engine=InnoDB;

create table join_22452_edge (
    id bigint primary key
) Engine=InnoDB;
