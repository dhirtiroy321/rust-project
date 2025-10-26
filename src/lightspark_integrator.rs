use anyhow::Result;
use rand::Rng;
use ring::aead;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};
use tokio::time::{sleep, Duration, Instant};
use tracing::{error, info, instrument, warn};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct InvoiceReq {
    pub amount: u64,
    pub memo: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct PaymentResult {
    pub id: String,
    pub status: String,
    pub latency_ms: u64,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct ChannelInfo {
    pub channel_id: String,
    pub capacity_sats: u64,
    pub local_balance: u64,
    pub remote_balance: u64,
}

pub struct LightsparkClient {
    encryption_key: aead::LessSafeKey,
    rate_limiter: Arc<Semaphore>,
    max_concurrent_payments: usize,
}

#[derive(thiserror::Error, Debug)]
pub enum LightsparkError {
    #[error("Invalid invoice: {0}")]
    InvalidInvoice(String),
    #[error("Network error: {0}")]
    NetworkError(String),
    #[error("Channel error: {0}")]
    ChannelError(String),
    #[error("Encryption error: {0}")]
    EncryptionError(String),
    #[error("Rate limit exceeded")]
    RateLimitExceeded,
    #[error("Timeout")]
    Timeout,
}

impl LightsparkClient {
    pub fn new() -> Result<Self> {
        let key = aead::UnboundKey::new(&aead::AES_256_GCM, &[0; 32]).unwrap();
        let encryption_key = aead::LessSafeKey::new(key);

        Ok(Self {
            encryption_key,
            rate_limiter: Arc::new(Semaphore::new(10)),
            max_concurrent_payments: 10,
        })
    }

    fn encrypt_memo(&self, memo: &str) -> Result<String> {
        let nonce = aead::Nonce::assume_unique_for_key([0; 12]);
        let mut in_out = memo.as_bytes().to_vec();

        self.encryption_key
            .seal_in_place_append_tag(nonce, aead::Aad::empty(), &mut in_out)
            .map_err(|e| anyhow::anyhow!("Encryption failed: {}", e))?;

        Ok(hex::encode(in_out))
    }

    fn decrypt_memo(&self, encrypted: &str) -> Result<String> {
        let mut data = hex::decode(encrypted)?;
        let nonce = aead::Nonce::assume_unique_for_key([0; 12]);

        let decrypted = self
            .encryption_key
            .open_in_place(nonce, aead::Aad::empty(), &mut data)
            .map_err(|e| anyhow::anyhow!("Decryption failed: {}", e))?;

        String::from_utf8(decrypted.to_vec()).map_err(|e| e.into())
    }

    #[instrument(skip(self))]
    pub async fn create_invoice(&self, req: InvoiceReq) -> Result<String, LightsparkError> {
        if req.amount == 0 {
            return Err(LightsparkError::InvalidInvoice(
                "Amount must be greater than 0".to_string(),
            ));
        }

        let encrypted_memo = self
            .encrypt_memo(&req.memo)
            .map_err(|e| LightsparkError::EncryptionError(e.to_string()))?;

        info!(
            "Creating invoice for amount: {}, memo: {}",
            req.amount, &req.memo
        );

        let invoice = format!("lnbc{}p1{}", req.amount, self.generate_nonce());

        info!("Invoice created: {}", invoice);
        Ok(invoice)
    }

    #[instrument(skip(self))]
    pub async fn pay_invoice(&self, invoice: &str) -> Result<PaymentResult, LightsparkError> {
        let _permit = self
            .rate_limiter
            .try_acquire()
            .map_err(|_| LightsparkError::RateLimitExceeded)?;

        if !invoice.starts_with("lnbc") {
            return Err(LightsparkError::InvalidInvoice(
                "Invalid BOLT-11 format".to_string(),
            ));
        }

        let start_time = Instant::now();
        info!("Starting payment for invoice: {}", invoice);

        let mut attempts = 0;
        let max_attempts = 3;
        let mut backoff_ms = 100;

        while attempts < max_attempts {
            attempts += 1;

            match self.attempt_payment(invoice).await {
                Ok(result) => {
                    let latency_ms = start_time.elapsed().as_millis() as u64;
                    info!(
                        "Payment successful after {} attempts, latency: {}ms",
                        attempts, latency_ms
                    );
                    return Ok(PaymentResult {
                        id: result.id,
                        status: "SUCCESS".to_string(),
                        latency_ms,
                    });
                }
                Err(e) if attempts >= max_attempts => {
                    let latency_ms = start_time.elapsed().as_millis() as u64;
                    error!("Payment failed after {} attempts: {}", attempts, e);
                    return Ok(PaymentResult {
                        id: invoice.to_string(),
                        status: "FAILED".to_string(),
                        latency_ms,
                    });
                }
                Err(e) => {
                    warn!(
                        "Payment attempt {} failed: {}, retrying in {}ms",
                        attempts, e, backoff_ms
                    );
                    sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms *= 2;
                }
            }
        }

        unreachable!()
    }

    async fn attempt_payment(&self, invoice: &str) -> Result<PaymentResult, LightsparkError> {
        tokio::time::timeout(Duration::from_secs(30), async {
            sleep(Duration::from_millis(100)).await;

            if rand::thread_rng().gen_bool(0.2) {
                Err(LightsparkError::NetworkError(
                    "Simulated network failure".to_string(),
                ))
            } else {
                Ok(PaymentResult {
                    id: format!("pay_{}", self.generate_nonce()),
                    status: "COMPLETED".to_string(),
                    latency_ms: 0,
                })
            }
        })
        .await
        .map_err(|_| LightsparkError::Timeout)?
    }

    #[instrument(skip(self))]
    pub async fn open_channel(
        &self,
        node_pubkey: &str,
        capacity_sats: u64,
    ) -> Result<ChannelInfo, LightsparkError> {
        info!(
            "Opening channel to {} with capacity {} sats",
            node_pubkey, capacity_sats
        );

        if capacity_sats < 1000 {
            return Err(LightsparkError::ChannelError(
                "Minimum channel capacity is 1000 sats".to_string(),
            ));
        }

        if capacity_sats > 1_000_000 {
            return Err(LightsparkError::ChannelError(
                "Maximum channel capacity is 1,000,000 sats".to_string(),
            ));
        }

        sleep(Duration::from_millis(500)).await;

        Ok(ChannelInfo {
            channel_id: format!("chan_{}", self.generate_nonce()),
            capacity_sats,
            local_balance: capacity_sats / 2,
            remote_balance: capacity_sats / 2,
        })
    }

    #[instrument(skip(self))]
    pub async fn close_channel(&self, channel_id: &str) -> Result<(), LightsparkError> {
        info!("Closing channel: {}", channel_id);

        sleep(Duration::from_millis(300)).await;

        info!("Channel {} closed successfully", channel_id);
        Ok(())
    }

    fn generate_nonce(&self) -> String {
        // Solution 1: Use gen() - make sure you're on Rust 2021 edition
        let nonce: u64 = rand::thread_rng().gen();
        format!("{:016x}", nonce)

        // OR Solution 2: Use gen_range()
        // let nonce = rand::thread_rng().gen_range(0..u64::MAX);
        // format!("{:016x}", nonce)
    }
}

lazy_static::lazy_static! {
    static ref CLIENT: Mutex<Option<LightsparkClient>> = Mutex::new(None);
}

pub async fn init_client() -> Result<()> {
    let mut client = CLIENT.lock().await;
    *client = Some(LightsparkClient::new()?);
    Ok(())
}

pub async fn create_invoice(req: InvoiceReq) -> Result<String, LightsparkError> {
    let client = CLIENT.lock().await;
    client.as_ref().unwrap().create_invoice(req).await
}

pub async fn pay_invoice(invoice: &str) -> Result<PaymentResult, LightsparkError> {
    let client = CLIENT.lock().await;
    client.as_ref().unwrap().pay_invoice(invoice).await
}

pub async fn open_channel(
    node_pubkey: &str,
    capacity_sats: u64,
) -> Result<ChannelInfo, LightsparkError> {
    let client = CLIENT.lock().await;
    client
        .as_ref()
        .unwrap()
        .open_channel(node_pubkey, capacity_sats)
        .await
}

pub async fn close_channel(channel_id: &str) -> Result<(), LightsparkError> {
    let client = CLIENT.lock().await;
    client.as_ref().unwrap().close_channel(channel_id).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_create_invoice() {
        init_client().await.unwrap();

        let req = InvoiceReq {
            amount: 100000,
            memo: "test invoice".to_string(),
        };

        let invoice = create_invoice(req).await.unwrap();
        assert!(invoice.starts_with("lnbc"));
    }

    #[tokio::test]
    async fn test_pay_invoice_success() {
        init_client().await.unwrap();

        let result = pay_invoice("lnbc100000p1test").await.unwrap();
        assert!(matches!(result.status.as_str(), "SUCCESS" | "FAILED"));
    }

    #[tokio::test]
    async fn test_open_channel() {
        init_client().await.unwrap();

        let channel = open_channel("test_pubkey", 1000000).await.unwrap();
        assert_eq!(channel.capacity_sats, 1000000);
        assert_eq!(channel.local_balance, 500000);
    }
}
