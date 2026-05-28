using System;
using System.Collections.Generic;
using System.Text;
using UnityEngine;
using Best.HTTP;
using Best.MQTT;
using Best.MQTT.Packets;
using Best.MQTT.Packets.Builders;
using Newtonsoft.Json;
using UniRx;
using UnityEngine.XR;
using Unity.XR.PXR;

namespace DM
{
    public class ControllerMqttTest : MonoBehaviour
    {
        private MQTTClient m_MqttClient;

        private void Start()
        {
            PXR_Manager.EnableVideoSeeThrough = true;
            GetControllerInfo();
            
            print("MQTT options set......");
            var options = new ConnectionOptionsBuilder()
                .WithTCP("47.96.170.89", 8003)
                .Build();

            m_MqttClient = new MQTTClient(options);

            print("MQTT start Connect......");
            m_MqttClient.OnConnected += OnConnected;
            m_MqttClient.OnError += OnError;
            m_MqttClient.BeginConnect(ConnectPacketBuilderCallback);
        }

        private void OnDestroy()
        {
            m_MqttClient?.CreateDisconnectPacketBuilder()
                .WithReasonCode(DisconnectReasonCodes.NormalDisconnection)
                .WithReasonString("Bye")
                .BeginDisconnect();
        }

        private void OnConnected(MQTTClient client)
        {
            print("Connected to MQTT server");
            string topic = "arm/pose/robot_test_arm";

            Observable.Interval(System.TimeSpan.FromSeconds(0.05f))
                .Subscribe(_ =>
                {
                    // 创建一个字典以便转换为 JSON
                    var jsonData = new Dictionary<string, float[]>
                    {
                        { "info", controllerInfo }
                    };

                    // 转换为 JSON 字符串
                    string json = JsonConvert.SerializeObject(jsonData, Formatting.Indented);

                    // 输出 JSON 字符串（可以改为保存到文件或其它用途）
                    Debug.Log(json);

                    client.CreateApplicationMessageBuilder(topic)
                        .WithQoS(QoSLevels.AtMostOnceDelivery)
                        .WithRetain(false)
                        .WithPayload(json)
                        .BeginPublish();
                })
                .AddTo(this);
        }

        private ConnectPacketBuilder ConnectPacketBuilderCallback(MQTTClient client, ConnectPacketBuilder builder)
        {
            return builder;
        }

        private void OnError(MQTTClient client, string reason)
        {
            print($"[{client.Options.Host}] OnError reason: <color=red>{reason}</color>");
            Debug.Log($"OnError reason: '{reason}'");
        }

        private readonly float[] controllerInfo = new float[15];

        public void GetControllerInfo()
        {
            var rightHandDevice = UnityEngine.XR.InputDevices.GetDeviceAtXRNode(UnityEngine.XR.XRNode.RightHand);
            Observable.EveryFixedUpdate()
                .Subscribe(_ =>
                {
                    rightHandDevice.TryGetFeatureValue(CommonUsages.trigger, out float triggerValue);
                    rightHandDevice.TryGetFeatureValue(CommonUsages.grip, out float gripValue);
                    rightHandDevice.TryGetFeatureValue(CommonUsages.devicePosition, out Vector3 posValue);
                    rightHandDevice.TryGetFeatureValue(CommonUsages.deviceRotation, out Quaternion rotValue);
                    rightHandDevice.TryGetFeatureValue(CommonUsages.primary2DAxis, out Vector2 joystickValue);
                    rightHandDevice.TryGetFeatureValue(CommonUsages.primary2DAxisClick, out bool joystickClick);
                    rightHandDevice.TryGetFeatureValue(CommonUsages.primaryButton, out bool buttonA);
                    rightHandDevice.TryGetFeatureValue(CommonUsages.secondaryButton, out bool buttonB);
                    controllerInfo[0] = posValue.x;
                    controllerInfo[1] = posValue.y;
                    controllerInfo[2] = posValue.z;
                    controllerInfo[3] = rotValue.x;
                    controllerInfo[4] = rotValue.y;
                    controllerInfo[5] = rotValue.z;
                    controllerInfo[6] = rotValue.w;
                    controllerInfo[7] = triggerValue;
                    controllerInfo[8] = joystickValue.x;
                    controllerInfo[9] = joystickValue.y;
                    controllerInfo[10] = joystickClick ? 1 : 0;
                    controllerInfo[11] = buttonA ? 1 : 0;
                    controllerInfo[12] = buttonB ? 1 : 0;
                    controllerInfo[13] = gripValue;
                    controllerInfo[14] = 0;

                });
        }

        private void DetermineDirection(Vector2 input)
        {
            // 归类方向
            if (input.magnitude < 0.5f) // 检查是否在可接受范围内
            {
                controllerInfo[7] = 0;
                controllerInfo[8] = 0;
                return;
            }

            if (Mathf.Abs(input.x) > Mathf.Abs(input.y)) // 判断主要方向
            {
                if (input.x > 0)
                {
                    // right
                    controllerInfo[7] = 0;
                    controllerInfo[8] = 1;
                }
                else
                {
                    //left
                    controllerInfo[7] = 0;
                    controllerInfo[8] = -1;
                }
            }
            else
            {
                if (input.y > 0)
                {
                    // up
                    controllerInfo[7] = 1;
                    controllerInfo[8] = 0;
                }
                else
                {
                    //down
                    controllerInfo[7] = -1;
                    controllerInfo[8] = 0;
                }
            }
        }
    }
}