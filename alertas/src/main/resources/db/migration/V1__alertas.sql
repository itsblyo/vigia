create table alerta (
    id             uuid primary key,
    tipo           text           not null,
    tarjeta        text           not null,
    transaccion_id uuid           not null,
    monto          numeric(12, 2) not null,
    detalle        text           not null,
    momento        timestamptz    not null,
    estado         text           not null default 'ABIERTA' check (estado in ('ABIERTA', 'FRAUDE', 'DESCARTADA')),
    resuelta_por   text,
    resuelta_en    timestamptz
);
create index alerta_reciente on alerta (momento desc);
