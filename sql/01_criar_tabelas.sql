CREATE TABLE deputados (
    id               INTEGER       PRIMARY KEY,
    nome             VARCHAR(100)  NOT NULL,
    sigla_partido    VARCHAR(20),
    sigla_uf         CHAR(2),
    id_legislatura   INTEGER,
    email            VARCHAR(100),
    url_foto         TEXT,
    carregado_em     TIMESTAMP     DEFAULT NOW()
);

CREATE TABLE despesas (
    id                   BIGSERIAL      PRIMARY KEY,
    deputado_id          INTEGER        NOT NULL REFERENCES deputados(id),
    ano                  SMALLINT       NOT NULL,
    mes                  SMALLINT       NOT NULL,
    tipo_despesa         VARCHAR(255),
    tipo_documento       VARCHAR(100),
    data_documento       DATE,
    num_documento        VARCHAR(100),
    valor_documento      NUMERIC(12,2),
    valor_glosa          NUMERIC(12,2),
    valor_liquido        NUMERIC(12,2),
    nome_fornecedor      VARCHAR(255),
    cnpj_cpf_fornecedor  VARCHAR(20),
    url_documento        TEXT,
    carregado_em         TIMESTAMP      DEFAULT NOW()
);