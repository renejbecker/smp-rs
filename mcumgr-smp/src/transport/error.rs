#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("Io: {0}")]
    Io(#[from] std::io::Error),
    #[error("SMP: {0}")]
    Smp(#[from] crate::smp::SmpError),
    #[cfg(feature = "transport-serial")]
    #[error("SmpTransport: {0}")]
    SmpTransport(#[from] super::smp_framing::SmpTransportError),
    #[cfg(feature = "transport-ble-async")]
    #[error("Bluetooth transport: {0}")]
    BLE(#[from] btleplug::Error),
    #[cfg(feature = "transport-chirpstack-mqtt-async")]
    #[error("MQTT client: {0}")]
    MqttClient(#[from] rumqttc::ClientError),
    #[cfg(feature = "transport-chirpstack-mqtt-async")]
    #[error("MQTT connection: {0}")]
    MqttConnection(#[from] rumqttc::ConnectionError),
    #[cfg(feature = "transport-chirpstack-mqtt-async")]
    #[error("MQTT message parsing: {0}")]
    MqttMessage(String),
    #[cfg(feature = "transport-chirpstack-mqtt-async")]
    #[error("JSON parsing: {0}")]
    Json(#[from] serde_json::Error),
    #[cfg(feature = "transport-chirpstack-mqtt-async")]
    #[error("Base64 decoding: {0}")]
    Base64(#[from] base64::DecodeError),
    #[cfg(feature = "transport-chirpstack-mqtt-async")]
    #[error("MQTT response timeout after {0:?}")]
    Timeout(std::time::Duration),
}

pub type Result<T = (), E = Error> = core::result::Result<T, E>;
