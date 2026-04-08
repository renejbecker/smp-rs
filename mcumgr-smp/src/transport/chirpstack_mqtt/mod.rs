use crate::transport::{
    error::Error,
    smp::SmpTransportAsync,
};
use async_trait::async_trait;
use base64::{engine::general_purpose, Engine};
use rumqttc::{
    AsyncClient,
    Event,
    EventLoop,
    Incoming,
    MqttOptions,
    QoS,
};
use serde_json::json;
use std::time::{
    Duration,
    SystemTime,
    UNIX_EPOCH,
};
use tokio::time::{
    timeout,
    Instant,
};

const SMP_FPORT: u64 = 2;

pub struct ChirpstackMqttTransport {
    client: AsyncClient,
    eventloop: EventLoop,
    dev_eui: String,
    downlink_topic: String,
    uplink_topic: String,
    response_timeout: Duration,
    rx_buffer: Vec<u8>,
}

fn build_downlink_payload(dev_eui: &str, frame: &[u8]) -> String {
    json!({
        "devEui": dev_eui,
        "confirmed": true,
        "fPort": SMP_FPORT,
        "data": general_purpose::STANDARD.encode(frame),
    })
    .to_string()
}

fn parse_uplink_payload(payload: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    let obj: serde_json::Value = serde_json::from_slice(payload)?;

    let fport = obj
        .get("fPort")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| Error::MqttMessage("missing or invalid field fPort".into()))?;

    if fport != SMP_FPORT {
        return Ok(None);
    }

    let data_b64 = obj
        .get("data")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| Error::MqttMessage("missing or invalid field data".into()))?;

    let data = general_purpose::STANDARD.decode(data_b64)?;
    Ok(Some(data))
}

fn try_extract_complete_frame(buffer: &mut Vec<u8>) -> Option<Vec<u8>> {
    if buffer.len() < 8 {
        return None;
    }

    let payload_len = u16::from_be_bytes([buffer[2], buffer[3]]) as usize;
    let frame_len = 8 + payload_len;
    if buffer.len() < frame_len {
        return None;
    }

    Some(buffer.drain(..frame_len).collect())
}

impl ChirpstackMqttTransport {
    pub async fn new(
        host: String,
        port: u16,
        app_id: String,
        dev_eui: String,
        username: Option<String>,
        password: Option<String>,
        response_timeout: Duration,
    ) -> Result<Self, Error> {
        let client_id_suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let client_id = format!("smp-rs-{dev_eui}-{client_id_suffix}");

        let mut options = MqttOptions::new(client_id, host, port);
        options.set_keep_alive(Duration::from_secs(20));
        if let Some(username) = username {
            options.set_credentials(username, password.unwrap_or_default());
        }

        let (client, eventloop) = AsyncClient::new(options, 10);

        let downlink_topic = format!("application/{app_id}/device/{dev_eui}/command/down");
        let uplink_wildcard = format!("application/{app_id}/device/{dev_eui}/event/+");
        let uplink_topic = format!("application/{app_id}/device/{dev_eui}/event/up");

        client
            .subscribe(uplink_wildcard, QoS::AtLeastOnce)
            .await?;

        Ok(Self {
            client,
            eventloop,
            dev_eui,
            downlink_topic,
            uplink_topic,
            response_timeout,
            rx_buffer: Vec::new(),
        })
    }
}

#[async_trait]
impl SmpTransportAsync for ChirpstackMqttTransport {
    async fn send(&mut self, frame: Vec<u8>) -> Result<(), Error> {
        self.client
            .publish(
                self.downlink_topic.clone(),
                QoS::AtLeastOnce,
                false,
                build_downlink_payload(&self.dev_eui, &frame),
            )
            .await?;

        Ok(())
    }

    async fn receive(&mut self) -> Result<Vec<u8>, Error> {
        let deadline = Instant::now() + self.response_timeout;

        loop {
            if let Some(frame) = try_extract_complete_frame(&mut self.rx_buffer) {
                return Ok(frame);
            }

            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Timeout(self.response_timeout));
            }

            let remaining = deadline - now;
            let event = match timeout(remaining, self.eventloop.poll()).await {
                Ok(evt) => evt?,
                Err(_) => return Err(Error::Timeout(self.response_timeout)),
            };

            match event {
                Event::Incoming(Incoming::Publish(msg)) => {
                    if msg.topic != self.uplink_topic {
                        continue;
                    }

                    if let Some(payload) = parse_uplink_payload(&msg.payload)? {
                        self.rx_buffer.extend_from_slice(&payload);
                    }
                }
                _ => continue,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn downlink_payload_contains_chirpstack_fields() {
        let frame = [0x01, 0x02, 0x03];
        let payload = build_downlink_payload("52e7075580220274", &frame);
        let parsed: serde_json::Value = serde_json::from_str(&payload).expect("valid JSON");

        assert_eq!(parsed["devEui"], "52e7075580220274");
        assert_eq!(parsed["confirmed"], true);
        assert_eq!(parsed["fPort"], SMP_FPORT);
        assert_eq!(parsed["data"], general_purpose::STANDARD.encode(frame));
    }

    #[test]
    fn uplink_payload_decodes_smp_frame() {
        let frame = vec![0xaa, 0xbb, 0xcc, 0xdd];
        let json = serde_json::json!({
            "fPort": 2,
            "data": general_purpose::STANDARD.encode(&frame),
        })
        .to_string();

        let decoded = parse_uplink_payload(json.as_bytes()).expect("parse success");
        assert_eq!(decoded, Some(frame));
    }

    #[test]
    fn uplink_payload_other_port_is_ignored() {
        let json = serde_json::json!({
            "fPort": 3,
            "data": "AAE=",
        })
        .to_string();

        let decoded = parse_uplink_payload(json.as_bytes()).expect("parse success");
        assert_eq!(decoded, None);
    }

    #[test]
    fn uplink_payload_rejects_invalid_base64() {
        let json = serde_json::json!({
            "fPort": 2,
            "data": "***notbase64***",
        })
        .to_string();

        let err = parse_uplink_payload(json.as_bytes()).expect_err("must fail");
        assert!(matches!(err, Error::Base64(_)));
    }

    #[test]
    fn fragmented_uplink_is_reassembled_into_single_frame() {
        let mut buffer = vec![0x01, 0x00, 0x00, 0x05, 0x00];
        assert_eq!(try_extract_complete_frame(&mut buffer), None);

        buffer.extend_from_slice(&[0x01, 0x2a, 0x00, 0xa1, 0x62, 0x72, 0x63, 0x00]);
        let frame = try_extract_complete_frame(&mut buffer).expect("complete frame");

        assert_eq!(frame, vec![0x01, 0x00, 0x00, 0x05, 0x00, 0x01, 0x2a, 0x00, 0xa1, 0x62, 0x72, 0x63, 0x00]);
        assert!(buffer.is_empty());
    }

    #[test]
    fn extractor_preserves_next_frame_bytes() {
        let mut buffer = vec![
            0x01, 0x00, 0x00, 0x01, 0x00, 0x01, 0x2a, 0x00, 0xf6,
            0x01, 0x00, 0x00, 0x01, 0x00, 0x01, 0x2b, 0x00, 0xf6,
        ];

        let first = try_extract_complete_frame(&mut buffer).expect("first frame");
        assert_eq!(first, vec![0x01, 0x00, 0x00, 0x01, 0x00, 0x01, 0x2a, 0x00, 0xf6]);
        assert_eq!(buffer, vec![0x01, 0x00, 0x00, 0x01, 0x00, 0x01, 0x2b, 0x00, 0xf6]);
    }
}
