# ThingsPanel MQTT Homie 4.0 connector | 1.0.0 candidate

Read-only southbound service-go / SDK v1.1.0. Distinct from generic MQTT mapping: discovers device identities from source protocol and reconciles bindings. No production or real hardware validation.

## Supported profile
Homie 4.0.0 only: <prefix>/<device>/$homie, $state=ready, <node>/<property>/$datatype and corresponding typed value topic. Default prefix homie. Float, integer (53-bit), true/false, string/enum/color; no writes. Retained state is a snapshot; observed_at indicates connector receipt time, not physical measurement time. Not Homie 5.

Sources: [MQTT Homie 4.0 documentation](https://github.com/homieiot/convention/tree/v4.0.0); independently implemented protocol parsing, no upstream addon source copied.

## Configuration and installation
Use manifest and candidate catalog entry. The GHCR reference is intended, not verified; catalog image ID placeholder requires actual local inspect. Official signed catalog independent. Operator sets MQTT_SOURCE_BROKER to approved broker (tcp://host:1883 on isolated private net or ssl://host:8883, certificate verified) and MQTT_SOURCE_ALLOWED_PREFIXES to comma-separated exact prefixes. Tenant sets topic_prefix, MQTT username/password (private restricted read-only source credentials), sample_seconds 4–120 default 15. The source broker is operator-owned; tenant cannot select arbitrary endpoint. Require tenant-separated broker or ACL and separate connector instance/networks; global prefix list alone is not tenant security. Do not expose any source broker anonymously. Fixture is loopback-only. Platform supplies CONNECTOR_SERVICE_IDENTIFIER=mqtt-homie, CONNECTOR_INSTANCE_ID, managed token, backend address and TP_MQTT_BROKER. Source and platform credentials remain separate. Use health /health (9001), then service access → discover → bind to a read-only model.

Fields are named p_ plus lowercase UTF-8 hex path, preserving original path without key collisions; e.g. p_74656d70657261747572655f43 = temperature_C. Discovery AdditionalInfo previews actual values. 1.0.1 candidate continuously subscribes to each bound device. Ready plus a valid property establishes status; non-ready, invalid/no values or disconnected source never fabricate zeros. Retained values are a state snapshot (receipt time only), not a fresh physical measurement. An unchanged retained snapshot is not repeatedly recorded during the same binding generation, including source reconnect. Live events use their own receipt times.

## Validation
Run go test ./..., go test -race ./..., go vet ./..., go mod verify. Tests include synthetic MQTT source through actual isolated broker, SDK handler discovery and add/delete, and downstream MQTT telemetry with platform-device token. No live ThingsPanel v1.4.10, signed catalog, hardware, or production access. See TEST_REPORT.md for results.

## License
First-party connector code Apache-2.0; retained independent dependencies under their own licenses, see NOTICE. SDK distribution authorized separately for these builds. No original WebThings MPL code copied.

## 1.0.1 候选配置与测试（未正式发版）
参考 [Homie 4.0.0 官方规范](https://homieiot.github.io/specification/spec-core-v4_0_0/)。管理员填经过批准的专用来源Broker和精确前缀；租户填只读账号密码与前缀（通常 homie），设备应公布4.0.0的身份、属性$datatype等规范字段、$state=ready。实际支持 $datatype typed value；其它版本/扩展不作保证。发现可预览状态快照，`sample_seconds`仅发现等待。绑定后持续订阅该设备专属主题，不再每轮重放留存历史；接收的状态快照不是实物测量时间。连续事件以实际接收时间发出，单个字段合法值才写，lost/disconnected/alert/sleeping 或源断开拒绝正常状态，更新后恢复同一ID。接入需按租户独立broker/ACL，且不使用平台MQTT做来源，控制不启用。旧绑定设备ID、字段名不变。实际现场固件及正式签名另验；突发过量或队列满时停止该会话重连，不保证断线期间事件历史完整。
