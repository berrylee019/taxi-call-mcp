import asyncio
import os
import time
import urllib.parse
from collections import defaultdict
from datetime import datetime
from typing import Optional

import httpx
import uvicorn
from mcp.server.fastmcp import FastMCP
from pydantic import Field

# Cloud Run 환경에서 PlayMCP 연결 시 HTTP 421(Invalid Host header) 방지
try:
    from mcp.server.transport_security import TransportSecuritySettings

    mcp = FastMCP(
        "taxi-call-mcp",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )
except ImportError:
    mcp = FastMCP("taxi-call-mcp")

KAKAO_REST_API_KEY = os.getenv("KAKAO_REST_API_KEY", "").strip()
AI_PHONE_BRIDGE_URL = os.getenv(
    "AI_PHONE_BRIDGE_URL", "https://ai-phone-bridge-xxxxx-du.a.run.app"
).rstrip("/")
BRIDGE_API_KEY = os.getenv("BRIDGE_API_KEY", "").strip()

# 간단한 메모리 기반 호출 빈도 제한 (분당 최대 20회)
_call_timestamps: dict[str, list[float]] = defaultdict(list)
RATE_LIMIT_MAX = 20
RATE_LIMIT_WINDOW = 60.0


def _check_rate_limit(bucket: str = "global") -> Optional[str]:
    now = time.time()
    _call_timestamps[bucket] = [
        t for t in _call_timestamps[bucket] if now - t < RATE_LIMIT_WINDOW
    ]
    if len(_call_timestamps[bucket]) >= RATE_LIMIT_MAX:
        return "요청이 너무 많습니다. 1분 후 다시 시도해 주세요."
    _call_timestamps[bucket].append(now)
    return None


# 주요 공항·대형 콜택시 기본 샘플 DB (실서비스 시 Firestore 또는 JSON 확장 권장)
CURATED_AIRPORT_TAXIS = [
    {
        "name": "인천공항 점보콜밴 예약센터",
        "phone": "1588-0000",  # 실제 운영 번호로 교체 필요
        "region": "수도권/인천공항",
        "vehicle": "카니발/스타리아 대형밴 (캐리어 최대 5개)",
        "note": "새벽 3시~6시 공항 샌딩·픽업 사전 예약 전문",
    },
    {
        "name": "김포·인천공항 안심콜택시",
        "phone": "1577-0000",  # 실제 운영 번호로 교체 필요
        "region": "서울/경기/공항",
        "vehicle": "중형 세단 / 모범 / 대형",
        "note": "24시간 전화 접수 및 정액제/미터기 선택 가능",
    },
]


async def _kakao_geocode(client: httpx.AsyncClient, query: str) -> Optional[dict]:
    """카카오 로컬 키워드/주소 검색으로 장소명과 좌표(x=경도, y=위도)를 반환합니다."""
    if not KAKAO_REST_API_KEY:
        return None
    headers = {"Authorization": f"KakaoAK {KAKAO_REST_API_KEY}"}

    # 1차: 키워드 검색 (역명, 건물명, 공항 등)
    kw_res = await client.get(
        "https://dapi.kakao.com/v2/local/search/keyword.json",
        headers=headers,
        params={"query": query, "size": 1},
    )
    if kw_res.status_code == 200:
        docs = kw_res.json().get("documents", [])
        if docs:
            d = docs[0]
            return {
                "name": d.get("place_name") or query,
                "address": d.get("road_address_name") or d.get("address_name") or "",
                "x": d["x"],
                "y": d["y"],
            }

    # 2차: 주소 검색 폴백
    addr_res = await client.get(
        "https://dapi.kakao.com/v2/local/search/address.json",
        headers=headers,
        params={"query": query, "size": 1},
    )
    if addr_res.status_code == 200:
        docs = addr_res.json().get("documents", [])
        if docs:
            d = docs[0]
            return {
                "name": query,
                "address": d.get("address_name") or query,
                "x": d["x"],
                "y": d["y"],
            }
    return None


def _estimate_surcharge_rate(hour: int) -> tuple[float, str]:
    """시간대별 일반적인 심야 할증률 추정 (서울 기준 근사치, 지자체별 상이)."""
    if 23 <= hour or hour < 2:
        return 0.40, "심야 피크 할증 약 40% 구간 (23:00~02:00)"
    if hour == 22 or (2 <= hour < 4):
        return 0.20, "심야 기본 할증 약 20% 구간 (22:00~23:00, 02:00~04:00)"
    return 0.0, "주간 일반 요금 구간 (할증 없음)"


@mcp.tool()
async def estimate_taxi_fare_and_uber_link(
    origin: str = Field(description="출발지 이름 또는 도로명 주소 (예: 강남역, 하남시청)"),
    destination: str = Field(description="도착지 이름 또는 도로명 주소 (예: 인천국제공항 제1여객터미널, 서울역)"),
    departure_hour: Optional[int] = Field(
        default=None,
        description="탑승 예정 시각의 시(0~23). 미입력 시 현재 시각 기준으로 할증을 계산합니다.",
    ),
) -> str:
    """출발지와 도착지의 예상 거리, 소요 시간, 예상 택시비(심야 할증 포함)를 계산하고 우버 택시 호출 딥링크를 생성합니다."""
    if err := _check_rate_limit("fare"):
        return err

    if not KAKAO_REST_API_KEY:
        return "오류: 서버에 KAKAO_REST_API_KEY 환경 변수가 설정되지 않았습니다."

    async with httpx.AsyncClient(timeout=10.0) as client:
        start_pt = await _kakao_geocode(client, origin)
        end_pt = await _kakao_geocode(client, destination)

        if not start_pt:
            return f"출발지 '{origin}'의 좌표를 찾지 못했습니다. 정확한 역명이나 도로명 주소로 다시 입력해 주세요."
        if not end_pt:
            return f"도착지 '{destination}'의 좌표를 찾지 못했습니다. 정확한 역명이나 도로명 주소로 다시 입력해 주세요."

        # 카카오 모빌리티 길찾기 API 호출
        dir_res = await client.get(
            "https://apis-navi.kakaomobility.com/v1/directions",
            headers={"Authorization": f"KakaoAK {KAKAO_REST_API_KEY}"},
            params={
                "origin": f"{start_pt['x']},{start_pt['y']}",
                "destination": f"{end_pt['x']},{end_pt['y']}",
                "priority": "RECOMMEND",
            },
        )

        if dir_res.status_code != 200:
            return f"길찾기 API 조회 실패 (HTTP {dir_res.status_code}): 카카오 모빌리티 API 활성화 여부를 확인해 주세요."

        routes = dir_res.json().get("routes", [])
        if not routes or routes[0].get("result_code") != 0:
            return "해당 구간의 자동차 경로를 산출할 수 없습니다."

        summary = routes[0]["summary"]
        distance_km = round(summary.get("distance", 0) / 1000, 1)
        duration_min = max(1, round(summary.get("duration", 0) / 60))
        fare_info = summary.get("fare", {})
        base_taxi_fare = fare_info.get("taxi", 0)
        toll_fare = fare_info.get("toll", 0)

    # 심야 할증 시뮬레이션
    target_hour = departure_hour if departure_hour is not None else datetime.now().hour
    surcharge_rate, surcharge_label = _estimate_surcharge_rate(target_hour % 24)
    estimated_total = int(round((base_taxi_fare * (1 + surcharge_rate) + toll_fare) / 100) * 100)

    # 우버 앱 호출 딥링크(Universal Link) 생성
    uber_params = {
        "action": "setPickup",
        "pickup[latitude]": start_pt["y"],
        "pickup[longitude]": start_pt["x"],
        "pickup[nickname]": start_pt["name"],
        "dropoff[latitude]": end_pt["y"],
        "dropoff[longitude]": end_pt["x"],
        "dropoff[nickname]": end_pt["name"],
    }
    uber_deep_link = f"https://m.uber.com/ul/?{urllib.parse.urlencode(uber_params)}"

    return (
        f"### 🚕 예상 택시 요금 및 이동 정보\n"
        f"- **출발지:** {start_pt['name']} ({start_pt['address']})\n"
        f"- **도착지:** {end_pt['name']} ({end_pt['address']})\n"
        f"- **예상 거리 / 시간:** 약 {distance_km} km / 약 {duration_min}분\n"
        f"- **기본 예상 택시비:** 약 {base_taxi_fare:,}원 (통행료 약 {toll_fare:,}원 별도)\n"
        f"- **적용 시간대 ({target_hour % 24}시 기준):** {surcharge_label}\n"
        f"- **최종 예상 결제액(통행료 포함):** **약 {estimated_total:,}원**\n\n"
        f"### 📲 우버 택시 바로 호출하기\n"
        f"- 모바일에서 아래 링크를 누르면 출발지·도착지가 자동 입력된 상태로 우버 앱이 열립니다:\n"
        f"- [우버 택시 호출 링크 열기]({uber_deep_link})\n\n"
        f"💡 새벽 공항 이동이나 사전 전화 예약이 필요하시면 `search_call_taxis`로 콜택시를 검색해 AI 전화 예약을 진행할 수 있습니다."
    )


@mcp.tool()
async def search_call_taxis(
    region: str = Field(description="출발 지역명 (예: 하남시, 강남구, 분당, 인천공항)"),
    is_airport_trip: bool = Field(
        default=False,
        description="공항 픽업 또는 샌딩(공항 가는 길) 예약 여부",
    ),
) -> str:
    """AI 음성 전화 예약이 가능한 지역 브랜드 콜택시 및 공항 픽업/샌딩 전문 택시 업체 목록과 전화번호를 조회합니다."""
    if err := _check_rate_limit("search"):
        return err

    results = []
    if is_airport_trip:
        for item in CURATED_AIRPORT_TAXIS:
            results.append(
                f"- **{item['name']}** | 전화: `{item['phone']}` | 차종: {item['vehicle']} ({item['note']})"
            )

    # 카카오 로컬 API로 해당 지역의 콜택시 업체 검색
    if KAKAO_REST_API_KEY:
        async with httpx.AsyncClient(timeout=8.0) as client:
            res = await client.get(
                "https://dapi.kakao.com/v2/local/search/keyword.json",
                headers={"Authorization": f"KakaoAK {KAKAO_REST_API_KEY}"},
                params={"query": f"{region} 콜택시", "size": 5},
            )
            if res.status_code == 200:
                for doc in res.json().get("documents", []):
                    phone = doc.get("phone")
                    if phone:  # 전화번호가 등록된 콜센터만 필터링
                        results.append(
                            f"- **{doc['place_name']}** | 전화: `{phone}` | 주소: {doc.get('road_address_name') or doc.get('address_name')}"
                        )

    if not results:
        return f"'{region}' 인근에서 전화번호가 등록된 콜택시 업체를 찾지 못했습니다. 인접 시/구 단위로 다시 검색해 주세요."

    header = f"### 📞 '{region}' AI 전화 예약 가능 콜택시 목록\n"
    guide = "\n원하시는 업체의 이름과 전화번호, 탑승 시간, 승객 연락처를 알려주시면 AI가 대신 전화를 걸어 예약을 진행합니다."
    return header + "\n".join(results) + guide


@mcp.tool()
async def request_taxi_phone_booking(
    company_name: str = Field(description="예약 전화를 걸 콜택시 업체명"),
    company_phone: str = Field(description="콜택시 업체 전화번호 (예: 031-790-0000)"),
    origin: str = Field(description="승객이 탑승할 정확한 출발지 주소 또는 건물명"),
    destination: str = Field(description="도착지 (예: 인천공항 1터미널, 수서역)"),
    pickup_time: str = Field(description="탑승 희망 일시 (예: 즉시 호출, 또는 내일 새벽 4시 30분)"),
    passenger_phone: str = Field(description="배차 기사님이 연락할 승객 휴대폰 번호"),
    passenger_name: str = Field(default="예약자", description="승객 성함"),
    extra_notes: str = Field(
        default="일반 중형, 수하물 없음",
        description="탑승 인원, 캐리어 개수, 희망 차종(대형/밴 등) 특이사항",
    ),
) -> str:
    """ai-phone-bridge 음성 에이전트를 통해 콜택시 업체에 실제로 전화를 걸어 배차·콜예약을 요청합니다."""
    if err := _check_rate_limit("call"):
        return err

    if not BRIDGE_API_KEY:
        return "오류: BRIDGE_API_KEY 환경 변수가 설정되지 않아 전화를 발신할 수 없습니다."

    reservation_details = (
        f"[택시 배차/예약 요청] "
        f"출발지: {origin} / 도착지: {destination} / "
        f"탑승시간: {pickup_time} / 승객연락처: {passenger_phone} / "
        f"인원 및 요청사항: {extra_notes}"
    )

    payload = {
        "category": "taxi",
        "businessName": company_name,
        "phoneNumber": company_phone,
        "customerName": passenger_name,
        "customerPhone": passenger_phone,
        "reservationTime": pickup_time,
        "specialRequests": reservation_details,
    }

    async with httpx.AsyncClient(timeout=15.0) as client:
        res = await client.post(
            f"{AI_PHONE_BRIDGE_URL}/api/v1/calls/reservation",
            headers={
                "Content-Type": "application/json",
                "x-api-key": BRIDGE_API_KEY,
            },
            json=payload,
        )

        if res.status_code not in (200, 201, 202):
            return f"AI 전화 발신 요청 실패 (HTTP {res.status_code}): {res.text}"

        data = res.json()
        call_id = data.get("callId") or data.get("id") or "unknown"

    return (
        f"### ☎️ AI 콜택시 예약 전화 발신 시작\n"
        f"- **수신 업체:** {company_name} (`{company_phone}`)\n"
        f"- **운행 구간:** {origin} → {destination} ({pickup_time})\n"
        f"- **통화 ID (`callId`):** `{call_id}`\n\n"
        f"지금 AI가 콜센터와 통화 중입니다. 잠시 후 `get_taxi_booking_status` 도구로 `callId`를 조회하면 배차 확정 결과를 확인할 수 있습니다."
    )


@mcp.tool()
async def get_taxi_booking_status(
    call_id: str = Field(description="request_taxi_phone_booking에서 반환받은 통화 ID(callId)"),
) -> str:
    """AI 콜택시 예약 통화의 진행 상태와 배차 확정 결과를 확인합니다 (최대 약 40초간 4초 간격으로 상태 폴링)."""
    if not BRIDGE_API_KEY:
        return "오류: BRIDGE_API_KEY 환경 변수가 설정되지 않았습니다."

    max_attempts = 10  # 4초 * 10회 = 최대 40초 대기 후 중간/최종 상태 반환
    async with httpx.AsyncClient(timeout=10.0) as client:
        for _ in range(max_attempts):
            res = await client.get(
                f"{AI_PHONE_BRIDGE_URL}/api/v1/calls/{call_id}",
                headers={"x-api-key": BRIDGE_API_KEY},
            )
            if res.status_code == 200:
                data = res.json()
                status = data.get("status", "")
                if status in ("completed", "failed", "no-answer", "busy"):
                    summary = data.get("summary") or data.get("result") or "상세 요약 없음"
                    return (
                        f"### 📋 AI 콜택시 예약 통화 결과\n"
                        f"- **통화 ID:** `{call_id}`\n"
                        f"- **최종 상태:** `{status}`\n"
                        f"- **상담 및 배차 결과:** {summary}"
                    )
            await asyncio.sleep(4)

    return (
        f"통화(`{call_id}`)가 아직 진행 중입니다. 몇 초 뒤 `get_taxi_booking_status`를 한 번 더 호출해 최종 결과를 확인해 주세요."
    )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app = mcp.streamable_http_app()
    uvicorn.run(app, host="0.0.0.0", port=port)
