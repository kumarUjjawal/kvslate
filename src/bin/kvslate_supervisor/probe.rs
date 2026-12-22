use kvslate::failover::{Config, Journal, Result, Target};
use redis::{Value, cmd};
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        pki_types::{CertificateDer, ServerName, pem::PemObject},
    },
};
use uuid::Uuid;

trait Stream: AsyncRead + AsyncWrite + Unpin {}
impl<T: AsyncRead + AsyncWrite + Unpin> Stream for T {}
type Socket = Box<dyn Stream + Send>;

pub struct Probe {
    connector: Option<TlsConnector>,
    password: Option<Vec<u8>>,
    operator_password: Option<Vec<u8>>,
    key: String,
    assignment: Option<(i64, Option<Uuid>)>,
    pub timeout: Duration,
}

impl Probe {
    pub fn new(config: &Config) -> Result<Self> {
        let connector = config
            .tls_ca
            .as_ref()
            .map(|path| -> Result<TlsConnector> {
                let mut roots = RootCertStore::empty();
                for cert in CertificateDer::pem_file_iter(path)? {
                    roots.add(cert?)?;
                }
                let config = ClientConfig::builder_with_provider(Arc::new(
                    tokio_rustls::rustls::crypto::aws_lc_rs::default_provider(),
                ))
                .with_safe_default_protocol_versions()?
                .with_root_certificates(roots)
                .with_no_client_auth();
                Ok(TlsConnector::from(Arc::new(config)))
            })
            .transpose()?;
        let password = read_password(config.password_file.as_deref())?;
        let operator_password = read_password(config.operator_password_file.as_deref())?;
        Ok(Self {
            connector,
            password,
            operator_password,
            key: match &config.shard {
                Some(shard) => shard.probe_key(&config.deployment)?,
                None => format!("__kvslate:failover:{}", config.deployment),
            },
            assignment: None,
            timeout: Duration::from_millis(config.probe_timeout_ms),
        })
    }

    pub async fn refresh(&mut self, config: &Config, journal: &Journal) -> Result<()> {
        if let Some((assignment, key)) = journal.probe_assignment(config, self.assignment).await? {
            self.assignment = Some(assignment);
            self.key = key;
        }
        Ok(())
    }

    async fn connect(
        &self,
        address: SocketAddr,
        name: Option<&str>,
        privileged: bool,
    ) -> Result<Socket> {
        let socket = TcpStream::connect(address).await?;
        socket.set_nodelay(true)?;
        let mut io: Socket = match &self.connector {
            Some(connector) => {
                let name = ServerName::try_from(
                    name.ok_or("missing failover TLS server name")?.to_owned(),
                )?;
                Box::new(connector.connect(name, socket).await?)
            }
            None => Box::new(socket),
        };
        if let Some(password) = if privileged {
            self.operator_password.as_ref()
        } else {
            self.password.as_ref()
        } {
            let user = if privileged { "operator" } else { "default" };
            let response = exchange(&mut io, cmd("AUTH").arg(user).arg(password)).await?;
            if response != Value::Okay {
                return Err("failover probe authentication failed".into());
            }
        } else if privileged {
            return Err("replication control requires an operator password".into());
        }
        Ok(io)
    }

    pub async fn durable(&self, address: SocketAddr, target: &Target) -> bool {
        let value = Uuid::new_v4().to_string();
        let response = self
            .at(
                address,
                target,
                &["SET", &self.key, &value, "PX", "30000"],
                false,
            )
            .await;
        matches!(response, Ok(Value::Okay))
    }

    pub async fn info(&self, target: &Target) -> Result<Info> {
        match self
            .at(
                target.probe_address(),
                target,
                &["INFO", "replication"],
                false,
            )
            .await?
        {
            Value::BulkString(body) => Info::parse(&body),
            _ => Err("invalid replication INFO reply".into()),
        }
    }

    pub async fn at(
        &self,
        address: SocketAddr,
        target: &Target,
        args: &[&str],
        privileged: bool,
    ) -> Result<Value> {
        tokio::time::timeout(self.timeout, async {
            let mut io = self
                .connect(address, target.tls_name.as_deref(), privileged)
                .await?;
            let (name, args) = args.split_first().ok_or("missing probe command")?;
            let mut command = cmd(name);
            for arg in args {
                command.arg(arg);
            }
            exchange(&mut io, &command).await
        })
        .await
        .map_err(|_| "failover probe timed out")?
    }
}

fn read_password(path: Option<&std::path::Path>) -> Result<Option<Vec<u8>>> {
    let Some(path) = path else { return Ok(None) };
    let mut bytes = std::fs::read(path).map_err(|_| "cannot read failover password file")?;
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    if bytes.is_empty() || bytes.len() > 1024 {
        return Err("invalid failover password file".into());
    }
    Ok(Some(bytes))
}

async fn exchange(io: &mut Socket, command: &redis::Cmd) -> Result<Value> {
    io.write_all(&command.get_packed_command()).await?;
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let count = io.read(&mut buffer).await?;
        if count == 0 || bytes.len() + count > 64 * 1024 {
            return Err("incomplete or oversized failover probe reply".into());
        }
        bytes.extend_from_slice(&buffer[..count]);
        if let Ok(value) = redis::parse_redis_value(&bytes) {
            return Ok(value);
        }
    }
}

pub struct Info(HashMap<String, String>);

impl Info {
    fn parse(bytes: &[u8]) -> Result<Self> {
        let mut fields = HashMap::new();
        for line in std::str::from_utf8(bytes)?.lines() {
            if line.starts_with('#') {
                continue;
            }
            if let Some((key, value)) = line.split_once(':')
                && fields.insert(key.to_owned(), value.to_owned()).is_some()
            {
                return Err("duplicate field in replication INFO".into());
            }
        }
        Ok(Self(fields))
    }

    pub fn get(&self, key: &str) -> &str {
        self.0.get(key).map_or("", String::as_str)
    }

    pub fn uuid(&self, key: &str) -> Option<Uuid> {
        Uuid::parse_str(self.get(key)).ok()
    }

    pub fn offset(&self, key: &str) -> Option<i64> {
        self.get(key).parse().ok()
    }
}
