use crate::database::Value;
use crate::sql::executor::QueryResult;
use crate::yaml::schema::SqlType;

/// PostgreSQL system catalog implementation
/// Provides essential pg_catalog tables that PostgreSQL clients expect
pub struct PostgresCatalog {
    pg_type: Vec<PgType>,
    pg_class: Vec<PgClass>,
    pg_attribute: Vec<PgAttribute>,
    pg_namespace: Vec<PgNamespace>,
    pg_database: Vec<PgDatabase>,
}

#[derive(Debug, Clone)]
pub struct PgType {
    pub oid: u32,
    pub typname: String,
    pub typnamespace: u32,
    pub typowner: u32,
    pub typlen: i16,
    pub typbyval: bool,
    pub typtype: char,
    pub typcategory: char,
    pub typispreferred: bool,
    pub typisdefined: bool,
    pub typdelim: char,
    pub typrelid: u32,
    pub typelem: u32,
    pub typarray: u32,
    pub typinput: String,
    pub typoutput: String,
    pub typreceive: String,
    pub typsend: String,
    pub typmodin: String,
    pub typmodout: String,
    pub typanalyze: String,
    pub typalign: char,
    pub typstorage: char,
    pub typnotnull: bool,
    pub typbasetype: u32,
    pub typtypmod: i32,
    pub typndims: i32,
    pub typcollation: u32,
    pub typdefaultbin: Option<String>,
    pub typdefault: Option<String>,
    pub typacl: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct PgClass {
    pub oid: u32,
    pub relname: String,
    pub relnamespace: u32,
    pub reltype: u32,
    pub reloftype: u32,
    pub relowner: u32,
    pub relam: u32,
    pub relfilenode: u32,
    pub reltablespace: u32,
    pub relpages: i32,
    pub reltuples: f32,
    pub relallvisible: i32,
    pub reltoastrelid: u32,
    pub relhasindex: bool,
    pub relisshared: bool,
    pub relpersistence: char,
    pub relkind: char,
    pub relnatts: i16,
    pub relchecks: i16,
    pub relhasrules: bool,
    pub relhastriggers: bool,
    pub relhassubclass: bool,
    pub relrowsecurity: bool,
    pub relforcerowsecurity: bool,
    pub relispopulated: bool,
    pub relreplident: char,
    pub relispartition: bool,
    pub relrewrite: u32,
    pub relfrozenxid: u32,
    pub relminmxid: u32,
    pub relacl: Option<Vec<String>>,
    pub reloptions: Option<Vec<String>>,
    pub relpartbound: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PgAttribute {
    pub attrelid: u32,
    pub attname: String,
    pub atttypid: u32,
    pub attstattarget: i32,
    pub attlen: i16,
    pub attnum: i16,
    pub attndims: i32,
    pub attcacheoff: i32,
    pub atttypmod: i32,
    pub attbyval: bool,
    pub attstorage: char,
    pub attalign: char,
    pub attnotnull: bool,
    pub atthasdef: bool,
    pub atthasmissing: bool,
    pub attidentity: char,
    pub attgenerated: char,
    pub attisdropped: bool,
    pub attislocal: bool,
    pub attinhcount: i32,
    pub attcollation: u32,
    pub attacl: Option<Vec<String>>,
    pub attoptions: Option<Vec<String>>,
    pub attfdwoptions: Option<Vec<String>>,
    pub attmissingval: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PgNamespace {
    pub oid: u32,
    pub nspname: String,
    pub nspowner: u32,
    pub nspacl: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct PgDatabase {
    pub oid: u32,
    pub datname: String,
    pub datdba: u32,
    pub encoding: i32,
    pub datcollate: String,
    pub datctype: String,
    pub datistemplate: bool,
    pub datallowconn: bool,
    pub datconnlimit: i32,
    pub datlastsysoid: u32,
    pub datfrozenxid: u32,
    pub datminmxid: u32,
    pub dattablespace: u32,
    pub datacl: Option<Vec<String>>,
}

impl PostgresCatalog {
    pub fn new() -> Self {
        let mut catalog = Self {
            pg_type: Vec::new(),
            pg_class: Vec::new(),
            pg_attribute: Vec::new(),
            pg_namespace: Vec::new(),
            pg_database: Vec::new(),
        };

        catalog.initialize_system_types();
        catalog.initialize_system_namespaces();
        catalog.initialize_system_databases();

        catalog
    }

    fn initialize_system_types(&mut self) {
        // Common PostgreSQL types with their OIDs
        let types = vec![
            (16, "bool", 'b', 'B', true, 1),
            (17, "bytea", 'b', 'U', false, -1),
            (18, "char", 'b', 'S', true, 1),
            (19, "name", 'b', 'S', false, 64),
            (20, "int8", 'b', 'N', true, 8),
            (21, "int2", 'b', 'N', true, 2),
            (23, "int4", 'b', 'N', true, 4),
            (25, "text", 'b', 'S', false, -1),
            (26, "oid", 'b', 'N', true, 4),
            (114, "json", 'b', 'U', false, -1),
            (142, "xml", 'b', 'U', false, -1),
            (700, "float4", 'b', 'N', true, 4),
            (701, "float8", 'b', 'N', true, 8),
            (1042, "bpchar", 'b', 'S', false, -1),
            (1043, "varchar", 'b', 'S', false, -1),
            (1082, "date", 'b', 'D', true, 4),
            (1083, "time", 'b', 'D', true, 8),
            (1114, "timestamp", 'b', 'D', true, 8),
            (1184, "timestamptz", 'b', 'D', true, 8),
            (1700, "numeric", 'b', 'N', false, -1),
            (2950, "uuid", 'b', 'U', false, 16),
            (3802, "jsonb", 'b', 'U', false, -1),
        ];

        for (oid, name, typtype, typcategory, typbyval, typlen) in types {
            self.pg_type.push(PgType {
                oid,
                typname: name.to_string(),
                typnamespace: 11, // pg_catalog namespace
                typowner: 10,     // postgres user
                typlen,
                typbyval,
                typtype,
                typcategory,
                typispreferred: false,
                typisdefined: true,
                typdelim: ',',
                typrelid: 0,
                typelem: 0,
                typarray: 0,
                typinput: format!("{}_in", name),
                typoutput: format!("{}_out", name),
                typreceive: format!("{}_recv", name),
                typsend: format!("{}_send", name),
                typmodin: "-".to_string(),
                typmodout: "-".to_string(),
                typanalyze: "-".to_string(),
                typalign: if typlen == -1 {
                    'i'
                } else if typlen <= 1 {
                    'c'
                } else if typlen <= 2 {
                    's'
                } else if typlen <= 4 {
                    'i'
                } else {
                    'd'
                },
                typstorage: if typlen == -1 { 'x' } else { 'p' },
                typnotnull: false,
                typbasetype: 0,
                typtypmod: -1,
                typndims: 0,
                typcollation: if typcategory == 'S' { 100 } else { 0 }, // default collation for strings
                typdefaultbin: None,
                typdefault: None,
                typacl: None,
            });
        }
    }

    fn initialize_system_namespaces(&mut self) {
        self.pg_namespace = vec![
            PgNamespace {
                oid: 11,
                nspname: "pg_catalog".to_string(),
                nspowner: 10,
                nspacl: None,
            },
            PgNamespace {
                oid: 2200,
                nspname: "public".to_string(),
                nspowner: 10,
                nspacl: None,
            },
            PgNamespace {
                oid: 13,
                nspname: "information_schema".to_string(),
                nspowner: 10,
                nspacl: None,
            },
        ];
    }

    fn initialize_system_databases(&mut self) {
        self.pg_database.push(PgDatabase {
            oid: 1,
            datname: "postgres".to_string(),
            datdba: 10,
            encoding: 6, // UTF8
            datcollate: "en_US.UTF-8".to_string(),
            datctype: "en_US.UTF-8".to_string(),
            datistemplate: false,
            datallowconn: true,
            datconnlimit: -1,
            datlastsysoid: 16383,
            datfrozenxid: 548,
            datminmxid: 1,
            dattablespace: 1663,
            datacl: None,
        });
    }

    pub fn add_user_table(
        &mut self,
        table_name: &str,
        table_oid: u32,
        columns: &[crate::database::Column],
    ) {
        // Add the table to pg_class
        self.pg_class.push(PgClass {
            oid: table_oid,
            relname: table_name.to_string(),
            relnamespace: 2200, // public schema
            reltype: 0,
            reloftype: 0,
            relowner: 10,
            relam: 0,
            relfilenode: table_oid,
            reltablespace: 0,
            relpages: 1,
            reltuples: 0.0,
            relallvisible: 0,
            reltoastrelid: 0,
            relhasindex: false,
            relisshared: false,
            relpersistence: 'p',
            relkind: 'r', // regular table
            relnatts: columns.len() as i16,
            relchecks: 0,
            relhasrules: false,
            relhastriggers: false,
            relhassubclass: false,
            relrowsecurity: false,
            relforcerowsecurity: false,
            relispopulated: true,
            relreplident: 'd',
            relispartition: false,
            relrewrite: 0,
            relfrozenxid: 548,
            relminmxid: 1,
            relacl: None,
            reloptions: None,
            relpartbound: None,
        });

        // Add columns to pg_attribute
        for (i, column) in columns.iter().enumerate() {
            let type_oid = self.sql_type_to_oid(&column.sql_type);

            self.pg_attribute.push(PgAttribute {
                attrelid: table_oid,
                attname: column.name.clone(),
                atttypid: type_oid,
                attstattarget: -1,
                attlen: self.get_type_len(type_oid),
                attnum: (i + 1) as i16,
                attndims: 0,
                attcacheoff: -1,
                atttypmod: -1,
                attbyval: self.is_type_byval(type_oid),
                attstorage: if self.is_type_varlena(type_oid) {
                    'x'
                } else {
                    'p'
                },
                attalign: self.get_type_align(type_oid),
                attnotnull: column.primary_key,
                atthasdef: false,
                atthasmissing: false,
                attidentity: ' ',
                attgenerated: ' ',
                attisdropped: false,
                attislocal: true,
                attinhcount: 0,
                attcollation: if matches!(
                    column.sql_type,
                    SqlType::Text | SqlType::Varchar(_) | SqlType::Char(_)
                ) {
                    100
                } else {
                    0
                },
                attacl: None,
                attoptions: None,
                attfdwoptions: None,
                attmissingval: None,
            });
        }
    }

    pub fn query_pg_type(&self, where_clause: Option<&str>) -> QueryResult {
        let columns = vec![
            "oid".to_string(),
            "typname".to_string(),
            "typnamespace".to_string(),
            "typowner".to_string(),
            "typlen".to_string(),
            "typbyval".to_string(),
            "typtype".to_string(),
            "typcategory".to_string(),
            "typispreferred".to_string(),
            "typisdefined".to_string(),
            "typdelim".to_string(),
            "typrelid".to_string(),
            "typelem".to_string(),
            "typarray".to_string(),
            "typinput".to_string(),
            "typoutput".to_string(),
            "typreceive".to_string(),
            "typsend".to_string(),
            "typmodin".to_string(),
            "typmodout".to_string(),
            "typanalyze".to_string(),
            "typalign".to_string(),
            "typstorage".to_string(),
            "typnotnull".to_string(),
            "typbasetype".to_string(),
            "typtypmod".to_string(),
            "typndims".to_string(),
            "typcollation".to_string(),
        ];

        let column_types = vec![
            SqlType::Integer,
            SqlType::Text,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Boolean,
            SqlType::Char(1),
            SqlType::Char(1),
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Char(1),
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Text,
            SqlType::Text,
            SqlType::Text,
            SqlType::Text,
            SqlType::Text,
            SqlType::Text,
            SqlType::Text,
            SqlType::Char(1),
            SqlType::Char(1),
            SqlType::Boolean,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
        ];

        let mut rows = Vec::new();
        for pg_type in &self.pg_type {
            // Simple filtering - in a real implementation, you'd parse the WHERE clause
            if where_clause.is_some() {
                // For now, just include common types that clients query for
                if ![
                    "bool",
                    "int4",
                    "int8",
                    "text",
                    "varchar",
                    "timestamp",
                    "numeric",
                    "oid",
                ]
                .contains(&pg_type.typname.as_str())
                {
                    continue;
                }
            }

            rows.push(vec![
                Value::Integer(pg_type.oid as i64),
                Value::Text(pg_type.typname.clone()),
                Value::Integer(pg_type.typnamespace as i64),
                Value::Integer(pg_type.typowner as i64),
                Value::Integer(pg_type.typlen as i64),
                Value::Boolean(pg_type.typbyval),
                Value::Text(pg_type.typtype.to_string()),
                Value::Text(pg_type.typcategory.to_string()),
                Value::Boolean(pg_type.typispreferred),
                Value::Boolean(pg_type.typisdefined),
                Value::Text(pg_type.typdelim.to_string()),
                Value::Integer(pg_type.typrelid as i64),
                Value::Integer(pg_type.typelem as i64),
                Value::Integer(pg_type.typarray as i64),
                Value::Text(pg_type.typinput.clone()),
                Value::Text(pg_type.typoutput.clone()),
                Value::Text(pg_type.typreceive.clone()),
                Value::Text(pg_type.typsend.clone()),
                Value::Text(pg_type.typmodin.clone()),
                Value::Text(pg_type.typmodout.clone()),
                Value::Text(pg_type.typanalyze.clone()),
                Value::Text(pg_type.typalign.to_string()),
                Value::Text(pg_type.typstorage.to_string()),
                Value::Boolean(pg_type.typnotnull),
                Value::Integer(pg_type.typbasetype as i64),
                Value::Integer(pg_type.typtypmod as i64),
                Value::Integer(pg_type.typndims as i64),
                Value::Integer(pg_type.typcollation as i64),
            ]);
        }

        QueryResult {
            columns,
            column_types,
            rows,
        }
    }

    pub fn query_pg_class(&self, where_clause: Option<&str>) -> QueryResult {
        let columns = vec![
            "oid".to_string(),
            "relname".to_string(),
            "relnamespace".to_string(),
            "reltype".to_string(),
            "relowner".to_string(),
            "relam".to_string(),
            "relfilenode".to_string(),
            "reltablespace".to_string(),
            "relpages".to_string(),
            "reltuples".to_string(),
            "relallvisible".to_string(),
            "reltoastrelid".to_string(),
            "relhasindex".to_string(),
            "relisshared".to_string(),
            "relpersistence".to_string(),
            "relkind".to_string(),
            "relnatts".to_string(),
            "relchecks".to_string(),
            "relhasrules".to_string(),
            "relhastriggers".to_string(),
            "relhassubclass".to_string(),
            "relrowsecurity".to_string(),
            "relforcerowsecurity".to_string(),
            "relispopulated".to_string(),
            "relreplident".to_string(),
            "relispartition".to_string(),
        ];

        let column_types = vec![
            SqlType::Integer,
            SqlType::Text,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Float,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Char(1),
            SqlType::Char(1),
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Char(1),
            SqlType::Boolean,
        ];

        let mut rows = Vec::new();
        for pg_class in &self.pg_class {
            // Simple filtering
            if let Some(where_clause) = where_clause {
                if where_clause.contains("relkind = 'r'") && pg_class.relkind != 'r' {
                    continue;
                }
            }

            rows.push(vec![
                Value::Integer(pg_class.oid as i64),
                Value::Text(pg_class.relname.clone()),
                Value::Integer(pg_class.relnamespace as i64),
                Value::Integer(pg_class.reltype as i64),
                Value::Integer(pg_class.relowner as i64),
                Value::Integer(pg_class.relam as i64),
                Value::Integer(pg_class.relfilenode as i64),
                Value::Integer(pg_class.reltablespace as i64),
                Value::Integer(pg_class.relpages as i64),
                Value::Float(pg_class.reltuples),
                Value::Integer(pg_class.relallvisible as i64),
                Value::Integer(pg_class.reltoastrelid as i64),
                Value::Boolean(pg_class.relhasindex),
                Value::Boolean(pg_class.relisshared),
                Value::Text(pg_class.relpersistence.to_string()),
                Value::Text(pg_class.relkind.to_string()),
                Value::Integer(pg_class.relnatts as i64),
                Value::Integer(pg_class.relchecks as i64),
                Value::Boolean(pg_class.relhasrules),
                Value::Boolean(pg_class.relhastriggers),
                Value::Boolean(pg_class.relhassubclass),
                Value::Boolean(pg_class.relrowsecurity),
                Value::Boolean(pg_class.relforcerowsecurity),
                Value::Boolean(pg_class.relispopulated),
                Value::Text(pg_class.relreplident.to_string()),
                Value::Boolean(pg_class.relispartition),
            ]);
        }

        QueryResult {
            columns,
            column_types,
            rows,
        }
    }

    pub fn query_pg_attribute(&self, where_clause: Option<&str>) -> QueryResult {
        let columns = vec![
            "attrelid".to_string(),
            "attname".to_string(),
            "atttypid".to_string(),
            "attstattarget".to_string(),
            "attlen".to_string(),
            "attnum".to_string(),
            "attndims".to_string(),
            "attcacheoff".to_string(),
            "atttypmod".to_string(),
            "attbyval".to_string(),
            "attstorage".to_string(),
            "attalign".to_string(),
            "attnotnull".to_string(),
            "atthasdef".to_string(),
            "attisdropped".to_string(),
            "attislocal".to_string(),
            "attinhcount".to_string(),
            "attcollation".to_string(),
        ];

        let column_types = vec![
            SqlType::Integer,
            SqlType::Text,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Boolean,
            SqlType::Char(1),
            SqlType::Char(1),
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Integer,
            SqlType::Integer,
        ];

        let mut rows = Vec::new();
        for pg_attr in &self.pg_attribute {
            // Simple filtering - ignore system columns
            if let Some(where_clause) = where_clause {
                if where_clause.contains("attnum > 0") && pg_attr.attnum <= 0 {
                    continue;
                }
                if where_clause.contains("NOT attisdropped") && pg_attr.attisdropped {
                    continue;
                }
            }

            rows.push(vec![
                Value::Integer(pg_attr.attrelid as i64),
                Value::Text(pg_attr.attname.clone()),
                Value::Integer(pg_attr.atttypid as i64),
                Value::Integer(pg_attr.attstattarget as i64),
                Value::Integer(pg_attr.attlen as i64),
                Value::Integer(pg_attr.attnum as i64),
                Value::Integer(pg_attr.attndims as i64),
                Value::Integer(pg_attr.attcacheoff as i64),
                Value::Integer(pg_attr.atttypmod as i64),
                Value::Boolean(pg_attr.attbyval),
                Value::Text(pg_attr.attstorage.to_string()),
                Value::Text(pg_attr.attalign.to_string()),
                Value::Boolean(pg_attr.attnotnull),
                Value::Boolean(pg_attr.atthasdef),
                Value::Boolean(pg_attr.attisdropped),
                Value::Boolean(pg_attr.attislocal),
                Value::Integer(pg_attr.attinhcount as i64),
                Value::Integer(pg_attr.attcollation as i64),
            ]);
        }

        QueryResult {
            columns,
            column_types,
            rows,
        }
    }

    pub fn query_pg_namespace(&self) -> QueryResult {
        let columns = vec![
            "oid".to_string(),
            "nspname".to_string(),
            "nspowner".to_string(),
        ];
        let column_types = vec![SqlType::Integer, SqlType::Text, SqlType::Integer];

        let rows = self
            .pg_namespace
            .iter()
            .map(|ns| {
                vec![
                    Value::Integer(ns.oid as i64),
                    Value::Text(ns.nspname.clone()),
                    Value::Integer(ns.nspowner as i64),
                ]
            })
            .collect();

        QueryResult {
            columns,
            column_types,
            rows,
        }
    }

    pub fn query_pg_database(&self) -> QueryResult {
        let columns = vec![
            "oid".to_string(),
            "datname".to_string(),
            "datdba".to_string(),
            "encoding".to_string(),
            "datcollate".to_string(),
            "datctype".to_string(),
            "datistemplate".to_string(),
            "datallowconn".to_string(),
            "datconnlimit".to_string(),
        ];

        let column_types = vec![
            SqlType::Integer,
            SqlType::Text,
            SqlType::Integer,
            SqlType::Integer,
            SqlType::Text,
            SqlType::Text,
            SqlType::Boolean,
            SqlType::Boolean,
            SqlType::Integer,
        ];

        let rows = self
            .pg_database
            .iter()
            .map(|db| {
                vec![
                    Value::Integer(db.oid as i64),
                    Value::Text(db.datname.clone()),
                    Value::Integer(db.datdba as i64),
                    Value::Integer(db.encoding as i64),
                    Value::Text(db.datcollate.clone()),
                    Value::Text(db.datctype.clone()),
                    Value::Boolean(db.datistemplate),
                    Value::Boolean(db.datallowconn),
                    Value::Integer(db.datconnlimit as i64),
                ]
            })
            .collect();

        QueryResult {
            columns,
            column_types,
            rows,
        }
    }

    fn sql_type_to_oid(&self, sql_type: &SqlType) -> u32 {
        match sql_type {
            SqlType::Boolean => 16,
            SqlType::Integer => 23,
            SqlType::BigInt => 20,
            SqlType::Float => 700,
            SqlType::Double => 701,
            SqlType::Decimal(_, _) => 1700,
            SqlType::Char(_) => 1042,
            SqlType::Varchar(_) => 1043,
            SqlType::Text => 25,
            SqlType::Date => 1082,
            SqlType::Time => 1083,
            SqlType::Timestamp => 1114,
            SqlType::Uuid => 2950,
            SqlType::Json => 3802,
        }
    }

    fn get_type_len(&self, oid: u32) -> i16 {
        match oid {
            16 => 1,    // bool
            20 => 8,    // int8
            21 => 2,    // int2
            23 => 4,    // int4
            26 => 4,    // oid
            700 => 4,   // float4
            701 => 8,   // float8
            1082 => 4,  // date
            1083 => 8,  // time
            1114 => 8,  // timestamp
            2950 => 16, // uuid
            _ => -1,    // variable length
        }
    }

    fn is_type_byval(&self, oid: u32) -> bool {
        matches!(oid, 16 | 20 | 21 | 23 | 26 | 700 | 701 | 1082 | 1083 | 1114)
    }

    fn is_type_varlena(&self, oid: u32) -> bool {
        match oid {
            25 | 114 | 1042 | 1043 | 3802 => true, // text, json, bpchar, varchar, jsonb
            _ => false,
        }
    }

    fn get_type_align(&self, oid: u32) -> char {
        match oid {
            16 => 'c',                          // bool - char alignment
            20 | 701 | 1114 => 'd',             // int8, float8, timestamp - double alignment
            21 => 's',                          // int2 - short alignment
            23 | 26 | 700 | 1082 | 1083 => 'i', // int4, oid, float4, date, time - int alignment
            _ => 'i',                           // default to int alignment
        }
    }
}

impl Default for PostgresCatalog {
    fn default() -> Self {
        Self::new()
    }
}
