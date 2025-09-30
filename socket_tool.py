import socket
import struct
import threading
import queue
import zlib
import json
import time
import logging
import subprocess
from typing import Optional, Dict, Any, Callable, List

# ==============================================================================
# == Part 1: 配置与日志
# ==============================================================================
VOICE_MODULE_HOST = '172.16.100.78' #! 请务必修改为您的语音模块的真实IP地址
VOICE_MODULE_PORT = 19199
MAX_DATA_LEN = 64 * 1024

# 调试模式 - 设为True可以看到详细的NLU数据结构 (问题解决后可以改回 False)
DEBUG_NLU = False

# --- 配置日志系统 ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(threadName)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

# ==============================================================================
# == Part 2: 协议常量
# ==============================================================================
SYNC_HEAD, USER_ID, MIN_PACKET_SIZE = 0xA5, 0x01, 9

class MsgType:
    HANDSHAKE_REQ = 0x01
    AIUI_CONFIG = 0x03
    AIUI_MSG = 0x04
    CTRL_MSG = 0x05
    ACK_MSG = 0xFF

# ==============================================================================
# == Part 3: AIUI Socket 通信库
# ==============================================================================
class AIUISocketCommunicator:
    def __init__(self, host: str, port: int = 19199):
        self.host, self.port = host, port
        self.connection: Optional[socket.socket] = None
        self._receiver_thread: Optional[threading.Thread] = None
        self._ping_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self.connected_event = threading.Event()
        self.message_queue = queue.Queue()
        self._send_lock = threading.Lock()
        self._msg_id_counter = 0

    def start_services(self):
        threading.Thread(target=self._connection_loop, daemon=True, name="ConnectionThread").start()
        self._ping_thread = threading.Thread(target=self._ping_check_loop, daemon=True, name="PingThread")
        self._ping_thread.start()

    def _connection_loop(self):
        while not self._stop_event.is_set():
            try:
                if self.connection: self.connection.close()
                self.connection = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.connection.settimeout(5)
                logging.info(f"Attempting to connect to {self.host}:{self.port}...")
                self.connection.connect((self.host, self.port))
                self.connection.settimeout(None)
                logging.info(f"Socket connection established.")
                self.connected_event.set()
                self._receiver_loop()
            except (ConnectionError, OSError, socket.timeout) as e:
                logging.warning(f"Connection error: {e}. Retrying in 5 seconds...")
                self.connected_event.clear()
                time.sleep(5)

    def _ping_check_loop(self):
        # ===================== 【修复 1: 禁用不稳定的Ping检查】 =====================
        # 外部 ping 检查机制不稳定，可能因网络环境阻止 ICMP 而导致误判并断线。
        # 主连接循环已有基于 TCP 错误的断线重连能力，故禁用此功能。
        # 直接让这个线程在启动后就一直“睡眠”，直到程序退出。
        logging.info("Ping check thread started but is disabled for stability.")
        self._stop_event.wait()
        logging.info("Ping check loop terminated.")
        # =========================================================================

    def disconnect(self):
        logging.info("Disconnecting...")
        self._stop_event.set()
        if self.connection:
            try: self.connection.shutdown(socket.SHUT_RDWR)
            except OSError: pass
            self.connection.close()

    def _calculate_checksum(self, data: bytes) -> int: return -sum(data) & 0xFF
    
    def _pack_message(self, msg_type: int, data: bytes = b'', msg_id_override: Optional[int] = None) -> bytes:
        data_len = len(data)
        with self._send_lock:
            msg_id = msg_id_override if msg_id_override is not None else self._msg_id_counter
            if msg_id_override is None:
                self._msg_id_counter = (self._msg_id_counter + 1) % 65536
            
            # ===================== 【修复 2: 修正变量名错误】 =====================
            # 原来的 `data_ len` 是一个 typo，已修正为 `data_len`
            header = struct.pack('<BBBH', SYNC_HEAD, USER_ID, msg_type, data_len)
            # ======================================================================

            msg_id_bytes = struct.pack('<H', msg_id)
            packet_without_checksum = header + msg_id_bytes + data
            checksum = self._calculate_checksum(packet_without_checksum)
            return packet_without_checksum + struct.pack('<B', checksum)

    def send_message(self, msg_type: int, data: bytes = b'', msg_id_override: Optional[int] = None):
        if not self.connected_event.is_set():
            logging.warning("Cannot send message: Not connected.")
            return
        packet = self._pack_message(msg_type, data, msg_id_override)
        try: self.connection.sendall(packet)
        except Exception as e:
            logging.error(f"Failed to send message: {e}")
            if self.connection: self.connection.close()
            self.connected_event.clear()
    
    def send_handshake(self): self.send_message(MsgType.HANDSHAKE_REQ, b'\xA5\x00\x00\x00')
    def send_ack(self, msg_id: int): self.send_message(MsgType.ACK_MSG, b'\xA5\x00\x00\x00', msg_id_override=msg_id)
    def send_aiui_config(self, appid: str, key: str):
        payload = {"type": "aiui_cfg", "content": {"login": {"appid": appid, "key": key}}}
        self.send_message(MsgType.AIUI_CONFIG, json.dumps(payload, ensure_ascii=False).encode('utf-8'))
    
    # --- 基础TTS控制指令 ---
    def send_tts_start(self, text: str):
        payload = {"type": "tts", "content": {"action": "start", "text": text}}
        self.send_message(MsgType.CTRL_MSG, json.dumps(payload, ensure_ascii=False).encode('utf-8'))
    def send_tts_pause(self):
        payload = {"type": "tts", "content": {"action": "pause"}}
        self.send_message(MsgType.CTRL_MSG, json.dumps(payload).encode('utf-8'))
    def send_tts_resume(self):
        payload = {"type": "tts", "content": {"action": "resume"}}
        self.send_message(MsgType.CTRL_MSG, json.dumps(payload).encode('utf-8'))
    def send_tts_stop(self):
        payload = {"type": "tts", "content": {"action": "stop"}}
        self.send_message(MsgType.CTRL_MSG, json.dumps(payload).encode('utf-8'))

    def get_message(self, timeout: Optional[float] = None) -> Optional[Dict[str, Any]]:
        try: return self.message_queue.get(block=True, timeout=timeout)
        except queue.Empty: return None

    def _receiver_loop(self):
        buffer = b''
        while not self._stop_event.is_set() and self.connected_event.is_set():
            try:
                read_bytes = self.connection.recv(1024)
                if not read_bytes:
                    logging.warning("Connection closed by peer.")
                    self.connected_event.clear(); break
                buffer += read_bytes
                while len(buffer) >= MIN_PACKET_SIZE:
                    if buffer[0] != SYNC_HEAD: buffer = buffer[1:]; continue
                    data_len = struct.unpack('<H', buffer[3:5])[0]
                    if data_len > MAX_DATA_LEN: logging.error(f"Insane data length: {data_len}. Discarding buffer."); buffer = b''; continue
                    packet_len = 7 + data_len + 1
                    if len(buffer) < packet_len: break
                    packet = buffer[:packet_len]; buffer = buffer[packet_len:]
                    received_checksum = packet[-1]
                    calculated_checksum = self._calculate_checksum(packet[:-1])
                    if received_checksum == calculated_checksum: self._process_packet(packet)
                    else: logging.warning(f"Checksum error! Rcv: {received_checksum}, Calc: {calculated_checksum}")
            except (IOError, socket.error) as e:
                logging.error(f"Receiver loop error: {e}.")
                self.connected_event.clear(); break

    def _process_packet(self, packet: bytes):
        msg_type, msg_id, data = packet[2], struct.unpack('<H', packet[5:7])[0], packet[7:-1]
        if msg_type in [MsgType.HANDSHAKE_REQ, MsgType.AIUI_MSG]:
            # logging.info(f"Auto-replying ACK for received msg_id: {msg_id}")
            self.send_ack(msg_id)
        parsed_message = {"msg_type": msg_type, "msg_id": msg_id}
        try:
            if msg_type == MsgType.AIUI_MSG:
                decompressed = zlib.decompress(data, 16 + zlib.MAX_WBITS)
                parsed_message['data'] = json.loads(decompressed.decode('utf-8'))
            elif msg_type == MsgType.ACK_MSG: parsed_message['data'] = {"status": "ACK_Received"}
        except Exception as e:
            logging.error(f"Failed to process packet data: {e}", exc_info=True); parsed_message['error'] = str(e)
        self.message_queue.put(parsed_message)

# ==============================================================================
# == Part 4: 对话记录器和TTS播放器
# ==============================================================================
class ConversationLogger:
    """对话记录器，记录用户输入和AI回复"""
    def __init__(self):
        self.conversations = []
        self.current_user_input = ""
        self.current_ai_response = ""
    
    def log_user_input(self, user_text: str):
        """记录用户输入"""
        self.current_user_input = user_text
        print(f"[用户说]: {user_text}")
        
    def log_ai_response(self, ai_text: str):
        """记录AI回复"""
        self.current_ai_response = ai_text
        print(f"[AI回复]: {ai_text}")
        
        # 将完整的一轮对话添加到记录中
        if self.current_user_input:
            conversation_turn = {
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                "user": self.current_user_input,
                "ai": self.current_ai_response
            }
            self.conversations.append(conversation_turn)
            
            # 清空当前对话，为下一轮做准备
            self.current_user_input = ""
            self.current_ai_response = ""
    
    def get_all_conversations(self):
        """获取所有对话记录"""
        return self.conversations
    
    def get_latest_conversation(self):
        """获取最新的对话"""
        return self.conversations[-1] if self.conversations else None
    
    def save_to_file(self, filename: str = "conversations.json"):
        """保存对话记录到文件"""
        try:
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(self.conversations, f, ensure_ascii=False, indent=2)
            print(f"对话记录已保存到: {filename}")
        except Exception as e:
            print(f"保存对话记录失败: {e}")

class TTSPlayerWithCompletion:
    """TTS播放器，支持播放完成检测"""
    
    def __init__(self, communicator: AIUISocketCommunicator):
        self._comm = communicator
        self._last_played_text = ""
        self._is_playing = False
        self._completion_callbacks: List[Callable[[], None]] = []

    def add_completion_callback(self, callback: Callable[[], None]):
        """添加播放完成回调函数"""
        self._completion_callbacks.append(callback)

    def play(self, text: str):
        """播放TTS"""
        if not text: return
        # logging.info(f"TTS command: PLAY -> '{text[:30]}...'")
        self._last_played_text = text
        self._is_playing = True
        self._comm.send_tts_start(text)

    def pause(self):
        logging.info("TTS command: PAUSE")
        self._comm.send_tts_pause()

    def resume(self):
        logging.info("TTS command: RESUME")
        self._comm.send_tts_resume()

    def stop(self):
        logging.info("TTS command: STOP")
        self._is_playing = False
        self._comm.send_tts_stop()

    def replay(self):
        """重播上次的文本"""
        logging.info("TTS command: REPLAY")
        if self._last_played_text:
            self.play(self._last_played_text)

    def is_playing(self) -> bool:
        """检查是否正在播放"""
        return self._is_playing

    def wait_for_completion(self, timeout: Optional[float] = None):
        """等待播放完成"""
        start_wait = time.time()
        while self._is_playing:
            if timeout and (time.time() - start_wait) > timeout:
                logging.warning("等待TTS完成超时")
                break
            time.sleep(0.1)

    def _on_tts_completed(self):
        """TTS播放完成时调用"""
        self._is_playing = False
        logging.info("*** TTS播放完成 ***")
        for callback in self._completion_callbacks:
            try:
                callback()
            except Exception as e:
                logging.error(f"TTS completion callback error: {e}")

# ==============================================================================
# == Part 5: 机器人大脑
# ==============================================================================
class RobotBrainWithCompletion:
    """机器人大脑，处理AIUI消息并控制对话流程"""
    
    def __init__(self, host: str, port: int):
        self.communicator = AIUISocketCommunicator(host, port)
        self.tts_player = TTSPlayerWithCompletion(self.communicator)
        self.conversation_logger = ConversationLogger()
        self._stop_event = threading.Event()
        self.aiui_type = ""  # 当前AIUI类型

    def get_aiui_type(self, data):
        """从AIUI消息中提取 'sub' 字段作为类型"""
        try:
            sub_value = data['content']['info']['data'][0]['params']['sub']
            self.aiui_type = sub_value
        except (KeyError, IndexError, TypeError):
            self.aiui_type = "" # 如果找不到，就清空

    def get_iat_result(self, data):
        """提取语音识别(iat)结果"""
        try:
            words = []
            ws_list = data.get('content', {}).get('result', {}).get('text', {}).get('ws', [])
            for item in ws_list:
                cw_list = item.get('cw', [])
                for cw in cw_list:
                    words.append(cw.get('w', ''))

            sn_value = data.get('content', {}).get('result', {}).get('text', {}).get('sn')
            ls_value = data.get('content', {}).get('result', {}).get('text', {}).get('ls')
            
            status_value = -1
            if (sn_value == 1):
                status_value = 0  # 开始
            elif (ls_value == True):
                status_value = 2  # 结束
            else:
                status_value = 1  # 中间
            
            result_string = ''.join(words)
            if (result_string != "" or status_value == 2):
                # if status_value == 0:
                #     logging.info(f"开始识别: {result_string}")
                # elif status_value == 1:
                #     logging.info(f"识别中: {result_string}")
                # elif status_value == 2:
                #     logging.info(f"识别完成: {result_string}")
                print("-" * 50)
                # 识别完成时记录用户输入
                if result_string.strip():
                    self.conversation_logger.log_user_input(result_string)
        except Exception as e:
            logging.error(f"提取语音识别结果失败: {e}")

    def get_nlp_result(self, data):
        """提取自然语言处理(nlp)结果"""
        try:
            text_value = data.get('content', {}).get('result', {}).get('nlp', {}).get('text')
            
            if text_value is not None:
                # 记录AI回复并播放
                self.conversation_logger.log_ai_response(text_value)
                # self.tts_player.play(text_value)
        except Exception as e:
            logging.error(f"提取AI回答失败: {e}")

    def get_intent_result(self, data):
        """提取意图识别(cbm_semantic)结果"""
        try:
            text_value = data.get('content', {}).get('result', {}).get('cbm_semantic', {}).get('text')
            if text_value:
                intent = json.loads(text_value)
                rc = intent['rc']
                if (rc == 0):
                    category = intent.get('category', "")
                    logging.info(f"技能/意图识别: {category}")
        except Exception as e:
            logging.error(f"提取意图识别失败: {e}")

    def _handle_tts_event(self, tts_content: dict):
        """处理TTS事件"""
        event_type = tts_content.get('eventType')
        
        if event_type == 0:
            # logging.info("TTS播放开始")
            self.tts_player._is_playing = True
        elif event_type == 1:
            error_code = tts_content.get('error', 0)
            if error_code != 0:
                logging.warning(f"TTS播放完成（但有错误码: {error_code}）")
            self.tts_player._on_tts_completed()

    def _message_processing_loop(self):
        logging.info("Message processing loop started.")
        while not self._stop_event.is_set():
            msg = self.communicator.get_message(timeout=1)
            if msg:
                msg_type = msg.get('msg_type')
                if msg_type == MsgType.AIUI_MSG and 'data' in msg:
                    aiui_data = msg['data']
                    
                    msg_type_str = aiui_data.get('type')
                    
                    if DEBUG_NLU:
                        print(f"\n收到AIUI消息，类型: {msg_type_str}")
                        print(f"完整数据: {json.dumps(aiui_data, ensure_ascii=False, indent=2)}")
                    
                    if msg_type_str == 'aiui_event':
                        self.get_aiui_type(aiui_data) # 这会设置 self.aiui_type
                        
                        # ===================== 【修复 3: 处理唤醒事件】 =====================
                        # 捕获 "keywords" 事件作为唤醒信号
                        if self.aiui_type == "keywords":
                            print("\n =========== 唤醒成功 =========== \n")
                            keyword_pinyin = aiui_data.get('content', {}).get('result', {}).get('ivw_result', {}).get('keyword', '未知唤醒词')
                            print(f'检测到唤醒词 {keyword_pinyin}')
                            self.tts_player.play('我在')
                            # 唤醒时，主动清空上一轮对话的残留状态，确保一个干净的开始
                            self.conversation_logger.current_user_input = ""
                            self.conversation_logger.current_ai_response = ""
                        # ==================================================================

                        elif self.aiui_type == "iat":
                            self.get_iat_result(aiui_data)
                        elif self.aiui_type == "nlp":
                            self.get_nlp_result(aiui_data)
                        elif self.aiui_type == "cbm_semantic":
                            self.get_intent_result(aiui_data)
                        else:
                            if DEBUG_NLU and self.aiui_type:
                                print(f"已忽略的AIUI子类型: {self.aiui_type}")
                                
                    elif msg_type_str == 'tts_event':
                        self._handle_tts_event(aiui_data.get('content', {}))
                    else:
                        if DEBUG_NLU and msg_type_str:
                            print(f"未处理的消息类型: {msg_type_str}")

    def start(self):
        self.communicator.start_services()
        logging.info("Waiting for connection to be established...")
        self.communicator.connected_event.wait(timeout=10)
        if self.communicator.connected_event.is_set():
            logging.info("Connection confirmed. Brain is running.")
            self.communicator.send_handshake()
            threading.Thread(target=self._message_processing_loop, daemon=True, name="MessageProcessor").start()
        else:
            logging.critical("Could not establish connection. Brain will not start.")

    def stop(self):
        logging.info("Stopping Robot Brain...")
        self._stop_event.set()
        self.communicator.disconnect()

# ==============================================================================
# == 使用示例
# ==============================================================================
def on_tts_completed():
    print(">>> TTS播放完成回调触发！<<<")

if __name__ == "__main__":
    brain = RobotBrainWithCompletion(host=VOICE_MODULE_HOST, port=VOICE_MODULE_PORT)
    
    # 注册播放完成回调
    brain.tts_player.add_completion_callback(on_tts_completed)
    
    brain.start()

    try:
        # 等待连接成功
        if not brain.communicator.connected_event.is_set():
            logging.error("Exiting demo because connection failed.")
            exit()

        print("=" * 50)
        print("语音对话系统已启动")
        print("- 系统会自动记录用户说话和AI回复的文字")
        print("- 可以与语音背包进行多轮对话")
        print("- 按 Ctrl+C 退出并保存对话记录")
        print("=" * 50)
        
        print("\n请开始与我对话（或说出唤醒词）...")
        
        # 主循环
        conversation_count = 0
        last_log_time = time.time()
        
        while True:
            time.sleep(1)
            
            # 检查是否有新的对话
            if len(brain.conversation_logger.conversations) > conversation_count:
                latest_conversation = brain.conversation_logger.get_latest_conversation()
                conversation_count = len(brain.conversation_logger.conversations)
                print(f"\n--- 对话 {conversation_count} ---")
                print(f"时间: {latest_conversation['timestamp']}")
                print(f"用户: {latest_conversation['user']}")
                print(f"AI: {latest_conversation['ai']}")
                print("-" * 30)
                last_log_time = time.time()
            
            # 每隔一段时间打印一次状态，避免无对话时终端太安静
            # if time.time() - last_log_time > 30:
            #     logging.info(f"系统运行中...（已记录{len(brain.conversation_logger.conversations)}轮对话）")
            #     last_log_time = time.time()
            
    except KeyboardInterrupt:
        print("\n正在保存对话记录并退出...")
        
        # 显示所有对话记录
        all_conversations = brain.conversation_logger.get_all_conversations()
        if all_conversations:
            print(f"\n本次会话共进行了 {len(all_conversations)} 轮对话:")
            print("="*50)
            for i, conv in enumerate(all_conversations, 1):
                print(f"第{i}轮对话 ({conv['timestamp']}):")
                print(f"  用户: {conv['user']}")
                print(f"  AI: {conv['ai']}")
                print("-" * 30)
            
            # 保存到文件
            brain.conversation_logger.save_to_file()
        else:
            print("本次会话没有记录到对话")
        
        logging.info("Interrupted by user. Shutting down.")
    finally:
        brain.stop()