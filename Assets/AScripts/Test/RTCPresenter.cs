using System;
using System.Collections;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Unity.WebRTC;
using UnityEngine;
using UnityEngine.Networking;
using UnityEngine.UI;
using Best.HTTP;

namespace DM
{
    public class RTCPresenter : MonoBehaviour
    {
        enum ProtocolOption
        {
            Default,
            UDP,
            TCP
        }

        [SerializeField] private RawImage receiveImage;
        [SerializeField] private RenderTexture rt;

        private RTCPeerConnection m_ReceivePc;
        private MediaStream m_ReceiveStream;
        private DelegateOnIceConnectionChange m_ReceiveOnIceConnectionChange;
        private DelegateOnIceCandidate m_ReceiveOnIceCandidate;
        private DelegateOnTrack m_ReceiveOntrack;
        private DelegateOnNegotiationNeeded m_ReceiveOnNegotiationNeeded;
        private bool m_VideoUpdateStarted;

        private void Awake()
        {
            m_ReceiveStream = new MediaStream();
        }

        private void Start()
        {
            m_ReceiveOnIceConnectionChange = state => { OnIceConnectionChange(m_ReceivePc, state); };
            m_ReceiveOnIceCandidate = candidate => { OnIceCandidate(m_ReceivePc, candidate); };
            m_ReceiveOntrack = e => { m_ReceiveStream.AddTrack(e.Track); };
            m_ReceiveOnNegotiationNeeded = () => { StartCoroutine(PeerNegotiationNeeded(m_ReceivePc)); };
            m_ReceiveStream.OnAddTrack = e =>
            {
                if (e.Track is VideoStreamTrack track)
                {
                    track.OnVideoReceived += tex =>
                    {
                        // receiveImage.texture = tex;
                        print($"test 111--------------------------");
                        Graphics.Blit(tex, rt);
                        receiveImage.texture = tex;
                        receiveImage.color = Color.white;
                    };
                }
            };

            ConnectToWebRTC();
        }

        private void ConnectToWebRTC()
        {
            // var configuration = GetSelectedSdpSemantics();
            // m_ReceivePc = new RTCPeerConnection(ref configuration);
            m_ReceivePc = new RTCPeerConnection();

            var transceiver = m_ReceivePc.AddTransceiver(TrackKind.Video);
            transceiver.Direction = RTCRtpTransceiverDirection.RecvOnly;

            // RTCSessionDescription offer = new RTCSessionDescription
            // {
            //     sdp = "localhost",
            //     type = RTCSdpType.Offer
            // };
            // m_ReceivePc.SetLocalDescription(ref offer);

            // RTCSessionDescription offer = new RTCSessionDescription();
            // yield return m_ReceivePc.CreateOffer().Then(desc =>
            // {
            //     offer = desc;
            //     return m_ReceivePc.SetLocalDescription(offer);
            // });

            m_ReceivePc.OnNegotiationNeeded = m_ReceiveOnNegotiationNeeded;
            m_ReceivePc.OnIceCandidate = m_ReceiveOnIceCandidate;
            m_ReceivePc.OnIceConnectionChange = m_ReceiveOnIceConnectionChange;
            m_ReceivePc.OnTrack = m_ReceiveOntrack;
        }

        private void OnIceConnectionChange(RTCPeerConnection pc, RTCIceConnectionState state)
        {
            Debug.Log($"{GetName(pc)} IceConnectionState: {state}");

            if (state == RTCIceConnectionState.Connected || state == RTCIceConnectionState.Completed)
            {
                StartCoroutine(CheckStats(pc));
            }
        }

        IEnumerator PeerNegotiationNeeded(RTCPeerConnection pc)
        {
            var op = pc.CreateOffer();
            yield return op;

            if (!op.IsError)
            {
                if (pc.SignalingState != RTCSignalingState.Stable)
                {
                    Debug.LogError($"{GetName(pc)} signaling state is not stable.");
                    yield break;
                }

                yield return StartCoroutine(OnCreateOfferSuccess(pc, op.Desc));
            }
            else
            {
                OnCreateSessionDescriptionError(op.Error);
            }
        }

        IEnumerator CheckStats(RTCPeerConnection pc)
        {
            yield return new WaitForSeconds(0.1f);
            if (pc == null)
                yield break;

            var op = pc.GetStats();
            yield return op;
            if (op.IsError)
            {
                Debug.LogErrorFormat("RTCPeerConnection.GetStats failed: {0}", op.Error);
                yield break;
            }

            RTCStatsReport report = op.Value;
            RTCIceCandidatePairStats activeCandidatePairStats = null;
            RTCIceCandidateStats remoteCandidateStats = null;

            foreach (var transportStatus in report.Stats.Values.OfType<RTCTransportStats>())
            {
                if (report.Stats.TryGetValue(transportStatus.selectedCandidatePairId, out var tmp))
                {
                    activeCandidatePairStats = tmp as RTCIceCandidatePairStats;
                }
            }

            if (activeCandidatePairStats == null || string.IsNullOrEmpty(activeCandidatePairStats.remoteCandidateId))
            {
                yield break;
            }

            foreach (var iceCandidateStatus in report.Stats.Values.OfType<RTCIceCandidateStats>())
            {
                if (iceCandidateStatus.Id == activeCandidatePairStats.remoteCandidateId)
                {
                    remoteCandidateStats = iceCandidateStatus;
                }
            }

            if (remoteCandidateStats == null || string.IsNullOrEmpty(remoteCandidateStats.Id))
            {
                yield break;
            }

            Debug.Log(
                $"{GetName(pc)} candidate stats Id:{remoteCandidateStats.Id}, Type:{remoteCandidateStats.candidateType}");
        }

        private void OnIceCandidate(RTCPeerConnection pc, RTCIceCandidate candidate)
        {
            Debug.Log($"{GetName(pc)} ICE candidate:\n {candidate.Candidate}");
        }

        private string GetName(RTCPeerConnection pc)
        {
            return (pc == m_ReceivePc) ? "pc receive" : "pc send";
        }

        private static RTCConfiguration GetSelectedSdpSemantics()
        {
            RTCConfiguration config = default;
            config.iceServers = new[] { new RTCIceServer { urls = new[] { "http://47.96.170.89:8000/api/v1/ice" } } };

            return config;
        }

        private IEnumerator OnCreateOfferSuccess(RTCPeerConnection pc, RTCSessionDescription desc)
        {
            Debug.Log($"Offer from {GetName(pc)}\n{desc.sdp}");
            Debug.Log($"{GetName(pc)} setLocalDescription start");
            var op = pc.SetLocalDescription(ref desc);
            yield return op;

            if (!op.IsError)
            {
                OnSetLocalSuccess(pc);
            }
            else
            {
                var error = op.Error;
                OnSetSessionDescriptionError(ref error);
                yield break;
            }

            Debug.Log($"{GetName(pc)} send post body start");
            string robotId = "01936c3a-751a-743b-ae1f-b33d41787358";
            string url = $"http://47.96.170.89:8000/rtc/v1/whep/?app=live&stream={robotId}&eip=47.96.170.89:8007";
            string answerSdp = string.Empty;
            yield return StartCoroutine(SendOffer(url, desc.sdp, (responseText) => { answerSdp = responseText; }));

            Debug.Log($"{GetName(pc)} createAnswer start");
            RTCSessionDescription answer = new RTCSessionDescription
            {
                sdp = answerSdp,
                type = RTCSdpType.Answer
            };
            yield return pc.SetRemoteDescription(ref answer);
            Debug.Log($"{GetName(pc)} createAnswer end");

            // Since the 'remote' side has no media stream we need
            // to pass in the right constraints in order for it to
            // accept the incoming offer of audio and video.

            // var op3 = pc.CreateAnswer();
            // yield return op3;
            // if (!op3.IsError)
            // {
            //     yield return OnCreateAnswerSuccess(pc, op3.Desc);
            // }
            // else
            // {
            //     OnCreateSessionDescriptionError(op3.Error);
            // }
        }

        private void OnSetLocalSuccess(RTCPeerConnection pc)
        {
            Debug.Log($"{GetName(pc)} SetLocalDescription complete");
        }

        void OnSetSessionDescriptionError(ref RTCError error)
        {
            Debug.LogError($"Error Detail Type: {error.message}");
        }

        private IEnumerator SendOffer(string url, string sdp, System.Action<string> callback)
        {
            Debug.Log($"url-----{url}");
            // 创建 POST 请求
            var request = HTTPRequest.CreatePost(new Uri(url), OnFinished);
            request.AddHeader("Content-Type", "application/sdp");
            // request.RawData = System.Text.Encoding.UTF8.GetBytes(sdp);
            var formStream = new Best.HTTP.Request.Upload.Forms.UrlEncodedStream();
            // 添加 SDP 到请求的表单数据中
            request.UploadSettings.UploadStream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(sdp));
            // formStream.AddField("sdp", sdp);
            // formStream.AddBinaryData("sdp", System.Text.Encoding.UTF8.GetBytes(sdp));
            // request.UploadSettings.UploadStream = formStream;

            // 发送请求
            request.Send();

            yield return StartCoroutine(request);

            yield break;

            void OnFinished(HTTPRequest req, HTTPResponse res)
            {
                if (res.IsSuccess)
                {
                    // 请求成功，调用回调并传递响应体
                    callback(res.DataAsText);
                }
                else
                {
                    // 请求失败，输出错误信息
                    Debug.LogError($"Error sending offer: {res.StatusCode} - {res.Message}");
                }
            }
        }

        IEnumerator OnCreateAnswerSuccess(RTCPeerConnection pc, RTCSessionDescription desc)
        {
            Debug.Log($"Answer from {GetName(pc)}:\n{desc.sdp}");
            Debug.Log($"{GetName(pc)} setLocalDescription start");
            var op = pc.SetLocalDescription(ref desc);
            yield return op;

            if (!op.IsError)
            {
                OnSetLocalSuccess(pc);
            }
            else
            {
                var error = op.Error;
                OnSetSessionDescriptionError(ref error);
            }

            Debug.Log($"{GetName(pc)} setRemoteDescription start");

            var op2 = pc.SetRemoteDescription(ref desc);
            yield return op2;
            if (!op2.IsError)
            {
                OnSetRemoteSuccess(pc);
            }
            else
            {
                var error = op2.Error;
                OnSetSessionDescriptionError(ref error);
            }
        }

        private void OnSetRemoteSuccess(RTCPeerConnection pc)
        {
            Debug.Log($"{GetName(pc)} SetRemoteDescription complete");
        }

        private static void OnCreateSessionDescriptionError(RTCError error)
        {
            Debug.LogError($"Error Detail Type: {error.message}");
        }
    }
}