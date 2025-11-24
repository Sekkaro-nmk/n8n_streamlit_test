import streamlit as st
import requests
import uuid
import time
from typing import Optional, Iterator
import json

# 페이지 설정
st.set_page_config(
    page_title="N8N 챗봇",
    page_icon="💬",
    layout="wide"
)

# N8N 웹훅 URL
WEBHOOK_URL = "https://sekkaro1.app.n8n.cloud/webhook/3688684f-09d7-4958-9be8-24c79b08fa23"

# 재시도 설정
MAX_RETRIES = 3
RETRY_DELAY = 2  # 초

def stream_response(chat_input: str, session_id: str, max_retries: int = MAX_RETRIES) -> Iterator[str]:
    """
    스트리밍 응답을 생성하는 제너레이터 함수
    """
    for attempt in range(max_retries):
        try:
            params = {
                "chatInput": chat_input,
                "sessionId": session_id
            }
            
            # 재시도 시 딜레이
            if attempt > 0:
                delay = RETRY_DELAY * (2 ** (attempt - 1))
                time.sleep(delay)
            
            response = requests.get(
                WEBHOOK_URL,
                params=params,
                timeout=60,
                stream=True,  # 스트리밍 활성화
                headers={
                    "User-Agent": "Streamlit-Chatbot/1.0",
                    "Accept": "text/event-stream, application/json"
                }
            )
            
            # 500 에러 처리
            if response.status_code == 500:
                if attempt < max_retries - 1:
                    continue
                else:
                    yield "⚠️ 서버에서 일시적인 오류가 발생했습니다. 잠시 후 다시 시도해주세요."
                    return
            
            response.raise_for_status()
            
            # Content-Type 확인
            content_type = response.headers.get('Content-Type', '').lower()
            
            # JSON 응답인 경우 (스트리밍이 아닌 경우)
            if 'application/json' in content_type:
                try:
                    response_data = response.json()
                    if "output" in response_data:
                        output_text = response_data["output"]
                        # JSON 응답도 스트리밍처럼 보이게 처리
                        for i in range(0, len(output_text), 3):
                            yield output_text[i:i+3]
                            time.sleep(0.01)  # 자연스러운 스트리밍 효과
                        return
                    else:
                        yield str(response_data)
                        return
                except json.JSONDecodeError:
                    pass
            
            # 스트리밍 응답 처리
            if 'text/event-stream' in content_type:
                # Server-Sent Events (SSE) 형식
                for line in response.iter_lines(decode_unicode=True):
                    if line:
                        if line.startswith('data: '):
                            data = line[6:]  # 'data: ' 제거
                            try:
                                json_data = json.loads(data)
                                if "output" in json_data:
                                    yield json_data["output"]
                                elif "text" in json_data:
                                    yield json_data["text"]
                                else:
                                    yield data
                            except json.JSONDecodeError:
                                yield data
                        elif line.startswith(':'):
                            continue  # 주석 라인 무시
                        else:
                            yield line
            else:
                # 일반 텍스트 스트리밍 (문자 단위)
                buffer = ""
                for chunk in response.iter_content(chunk_size=1, decode_unicode=True):
                    if chunk:
                        buffer += chunk
                        # 문장 단위로 출력 (더 자연스러운 스트리밍)
                        if chunk in ['.', '!', '?', '\n', '。', '！', '？', ' ', ',', '，'] or len(buffer) >= 5:
                            if buffer:
                                yield buffer
                                buffer = ""
                                time.sleep(0.02)  # 자연스러운 타이핑 효과
                
                # 남은 버퍼 출력
                if buffer:
                    yield buffer
            
            # 성공적으로 완료되면 반복 종료
            return
                
        except requests.exceptions.Timeout:
            if attempt < max_retries - 1:
                continue
            else:
                yield "⚠️ 요청 시간이 초과되었습니다. 네트워크 연결을 확인해주세요."
                return
                
        except requests.exceptions.ConnectionError:
            if attempt < max_retries - 1:
                continue
            else:
                yield "⚠️ 서버에 연결할 수 없습니다. 인터넷 연결을 확인해주세요."
                return
                
        except requests.exceptions.HTTPError as e:
            if hasattr(e, 'response') and e.response is not None:
                status_code = e.response.status_code
                if status_code == 500 and attempt < max_retries - 1:
                    continue
                else:
                    yield f"⚠️ HTTP 오류가 발생했습니다: {status_code}"
                    return
            else:
                if attempt < max_retries - 1:
                    continue
                else:
                    yield f"⚠️ HTTP 오류가 발생했습니다: {str(e)}"
                    return
                    
        except requests.exceptions.RequestException as e:
            if attempt < max_retries - 1:
                continue
            else:
                yield f"⚠️ 요청 중 오류가 발생했습니다: {str(e)}"
                return
    
    # 모든 재시도 실패
    yield "⚠️ 최대 재시도 횟수를 초과했습니다. 잠시 후 다시 시도해주세요."

def send_request_with_retry(chat_input: str, session_id: str, max_retries: Optional[int] = None, use_streaming: bool = False) -> Optional[dict]:
    """
    재시도 로직이 포함된 요청 함수
    """
    if max_retries is None:
        max_retries = st.session_state.get("max_retries", MAX_RETRIES)
    
    for attempt in range(max_retries):
        try:
            params = {
                "chatInput": chat_input,
                "sessionId": session_id
            }
            
            # 요청 간 딜레이 추가 (서버 부하 방지)
            if attempt > 0:
                delay = RETRY_DELAY * (2 ** (attempt - 1))  # Exponential backoff
                time.sleep(delay)
            
            response = requests.get(
                WEBHOOK_URL, 
                params=params, 
                timeout=60,
                headers={
                    "User-Agent": "Streamlit-Chatbot/1.0"
                }
            )
            
            # 500 에러인 경우 재시도
            if response.status_code == 500:
                if attempt < max_retries - 1:
                    continue
                else:
                    return {
                        "error": True,
                        "message": "서버에서 일시적인 오류가 발생했습니다. 잠시 후 다시 시도해주세요.",
                        "status_code": 500
                    }
            
            response.raise_for_status()
            
            # 성공적인 응답 처리
            try:
                response_data = response.json()
                if "output" in response_data:
                    return {
                        "error": False,
                        "output": response_data["output"]
                    }
                else:
                    return {
                        "error": False,
                        "output": str(response_data)
                    }
            except ValueError:
                return {
                    "error": False,
                    "output": response.text
                }
                
        except requests.exceptions.Timeout:
            if attempt < max_retries - 1:
                continue
            else:
                return {
                    "error": True,
                    "message": "요청 시간이 초과되었습니다. 네트워크 연결을 확인해주세요.",
                    "status_code": None
                }
                
        except requests.exceptions.ConnectionError:
            if attempt < max_retries - 1:
                continue
            else:
                return {
                    "error": True,
                    "message": "서버에 연결할 수 없습니다. 인터넷 연결을 확인해주세요.",
                    "status_code": None
                }
                
        except requests.exceptions.HTTPError as e:
            # HTTPError는 response 객체를 가지고 있음
            if hasattr(e, 'response') and e.response is not None:
                status_code = e.response.status_code
                if status_code == 500 and attempt < max_retries - 1:
                    continue
                else:
                    return {
                        "error": True,
                        "message": f"HTTP 오류가 발생했습니다: {status_code}",
                        "status_code": status_code
                    }
            else:
                if attempt < max_retries - 1:
                    continue
                else:
                    return {
                        "error": True,
                        "message": f"HTTP 오류가 발생했습니다: {str(e)}",
                        "status_code": None
                    }
                
        except requests.exceptions.RequestException as e:
            if attempt < max_retries - 1:
                continue
            else:
                return {
                    "error": True,
                    "message": f"요청 중 오류가 발생했습니다: {str(e)}",
                    "status_code": None
                }
    
    return {
        "error": True,
        "message": "최대 재시도 횟수를 초과했습니다. 잠시 후 다시 시도해주세요.",
        "status_code": None
    }

# 세션 상태 초기화
if "messages" not in st.session_state:
    st.session_state.messages = []
    
if "session_id" not in st.session_state:
    st.session_state.session_id = str(uuid.uuid4())

# 제목 및 설명
st.title("💬 N8N 챗봇")
st.markdown("---")

# 채팅 히스토리 표시
for message in st.session_state.messages:
    with st.chat_message(message["role"]):
        st.markdown(message["content"])

# 사용자 입력 받기
if prompt := st.chat_input("메시지를 입력하세요..."):
    # 사용자 메시지를 채팅에 추가
    st.session_state.messages.append({"role": "user", "content": prompt})
    with st.chat_message("user"):
        st.markdown(prompt)
    
    # 챗봇 응답 생성
    with st.chat_message("assistant"):
        # 스트리밍 모드 사용 여부 확인
        use_streaming = st.session_state.get("use_streaming", True)
        
        if use_streaming:
            # 스트리밍 모드
            try:
                full_response = ""
                response_placeholder = st.empty()
                
                # 스트리밍 응답 생성
                for chunk in stream_response(
                    prompt, 
                    st.session_state.session_id,
                    max_retries=st.session_state.get("max_retries", MAX_RETRIES)
                ):
                    full_response += chunk
                    response_placeholder.markdown(full_response + "▌")
                
                # 최종 응답 표시 (커서 제거)
                response_placeholder.markdown(full_response)
                assistant_response = full_response
                
            except Exception as e:
                error_message = f"스트리밍 중 오류가 발생했습니다: {str(e)}"
                st.error(f"⚠️ {error_message}")
                
                # 재시도 버튼 제공
                if st.button("🔄 다시 시도", key=f"retry_{len(st.session_state.messages)}"):
                    st.rerun()
                
                assistant_response = error_message
        else:
            # 기존 방식 (비스트리밍)
            with st.spinner("응답을 생성하는 중..."):
                result = send_request_with_retry(
                    prompt, 
                    st.session_state.session_id,
                    max_retries=st.session_state.get("max_retries", MAX_RETRIES),
                    use_streaming=False
                )
                
                if result["error"]:
                    # 에러 메시지 표시
                    error_message = result["message"]
                    st.error(f"⚠️ {error_message}")
                    
                    # 재시도 버튼 제공
                    if st.button("🔄 다시 시도", key=f"retry_{len(st.session_state.messages)}"):
                        st.rerun()
                    
                    assistant_response = error_message
                else:
                    assistant_response = result["output"]
                    st.markdown(assistant_response)
        
        # 응답 저장
        st.session_state.messages.append({"role": "assistant", "content": assistant_response})

# 사이드바에 세션 정보 표시
with st.sidebar:
    st.header("세션 정보")
    st.text(f"세션 ID: {st.session_state.session_id[:8]}...")
    
    st.markdown("---")
    st.header("설정")
    
    # 스트리밍 모드 설정
    if "use_streaming" not in st.session_state:
        st.session_state.use_streaming = True
    
    st.session_state.use_streaming = st.toggle(
        "스트리밍 모드",
        value=st.session_state.use_streaming,
        help="응답을 실시간으로 스트리밍하여 표시합니다"
    )
    
    # 재시도 설정
    if "max_retries" not in st.session_state:
        st.session_state.max_retries = MAX_RETRIES
    
    st.session_state.max_retries = st.slider(
        "최대 재시도 횟수",
        min_value=1,
        max_value=5,
        value=st.session_state.max_retries,
        help="서버 오류 발생 시 자동으로 재시도하는 횟수"
    )
    
    st.markdown("---")
    
    if st.button("새 세션 시작"):
        st.session_state.messages = []
        st.session_state.session_id = str(uuid.uuid4())
        st.rerun()
    
    if st.button("채팅 기록 지우기"):
        st.session_state.messages = []
        st.rerun()
    
    st.markdown("---")
    st.markdown("### 사용 방법")
    st.markdown("1. 아래 입력창에 메시지를 입력하세요")
    st.markdown("2. Enter 키를 누르거나 전송 버튼을 클릭하세요")
    st.markdown("3. 챗봇의 응답을 실시간으로 확인하세요")
    st.markdown("4. 오류 발생 시 자동으로 재시도됩니다")
    st.markdown("5. 스트리밍 모드를 끄면 기존 방식으로 작동합니다")

