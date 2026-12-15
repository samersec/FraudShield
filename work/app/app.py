import json
import time
import uuid

import streamlit as st
from kafka import KafkaConsumer, KafkaProducer

KAFKA_BOOTSTRAP = "kafka:9092"
REQUEST_TOPIC = "fraud-applications"
RESULT_TOPIC = "fraud-results"
RESPONSE_TIMEOUT_SECONDS = 90

st.set_page_config(page_title="FraudShield", page_icon="🛡️", layout="wide")

st.title("🛡️ FraudShield")
st.subheader("Bank Account Fraud Detection")
st.caption("Real-time fraud-risk assessment powered by Kafka and Spark MLlib.")

def send_and_wait(application):
    request_id = str(uuid.uuid4())
    application["request_id"] = request_id

    # Subscribe before sending so the response consumer is ready for this request.
    consumer = KafkaConsumer(
        RESULT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="latest",
        enable_auto_commit=False,
        group_id=f"fraudshield-ui-{request_id}",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        consumer_timeout_ms=1000,
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )

    try:
        # Join the response topic and establish the latest offset before publishing.
        consumer.poll(timeout_ms=1500)
        producer.send(REQUEST_TOPIC, value=application).get(timeout=15)
        producer.flush()

        deadline = time.time() + RESPONSE_TIMEOUT_SECONDS
        while time.time() < deadline:
            records = consumer.poll(timeout_ms=1000)
            for messages in records.values():
                for message in messages:
                    result = message.value
                    if result.get("request_id") == request_id:
                        return result
        raise TimeoutError(
            "No prediction was received. Check that the Spark streaming consumer is running."
        )
    finally:
        producer.close()
        consumer.close()


with st.form("application_form"):
    st.markdown("### 👤 Applicant information")
    left, right = st.columns(2)

    with left:
        st.markdown("#### Personal and application data")
        income = st.number_input("Income", value=0.5)
        name_email_similarity = st.slider("Name / email similarity", 0.0, 1.0, 0.5)
        prev_address_months_count = st.number_input("Previous address duration (months)", value=12)
        current_address_months_count = st.number_input("Current address duration (months)", value=25)
        customer_age = st.number_input("Customer age", min_value=18, max_value=100, value=30)
        days_since_request = st.number_input("Days since request", value=0.02)
        intended_balcon_amount = st.number_input("Intended balance amount", value=100.0)
        payment_type = st.selectbox("Payment type", ["AA", "AB", "AC", "AD", "AE"])
        zip_count_4w = st.number_input("ZIP requests (4 weeks)", value=1200)
        velocity_6h = st.number_input("Velocity (6 hours)", value=1500.0)
        velocity_24h = st.number_input("Velocity (24 hours)", value=2500.0)
        velocity_4w = st.number_input("Velocity (4 weeks)", value=5000.0)
        bank_branch_count_8w = st.number_input("Bank branch count (8 weeks)", value=10)
        date_of_birth_distinct_emails_4w = st.number_input("Distinct DOB emails (4 weeks)", value=2)
        employment_status = st.selectbox("Employment status", ["CA", "CB", "CC", "CD", "CE", "CF", "CG"])
        credit_risk_score = st.number_input("Credit risk score", value=150)

    with right:
        st.markdown("#### Financial and device data")
        email_is_free = st.selectbox("Free email", [0, 1])
        housing_status = st.selectbox("Housing status", ["BA", "BB", "BC", "BD", "BE", "BF", "BG"])
        phone_home_valid = st.selectbox("Valid home phone", [0, 1])
        phone_mobile_valid = st.selectbox("Valid mobile phone", [0, 1])
        bank_months_count = st.number_input("Bank history (months)", value=12)
        has_other_cards = st.selectbox("Has other cards", [0, 1])
        proposed_credit_limit = st.number_input("Proposed credit limit", value=200.0)
        foreign_request = st.selectbox("Foreign request", [0, 1])
        source = st.selectbox("Application source", ["INTERNET", "TELEAPP"])
        session_length_in_minutes = st.number_input("Session length (minutes)", value=5.0)
        device_os = st.selectbox("Device OS", ["linux", "windows", "macintosh", "other", "x11"])
        keep_alive_session = st.selectbox("Keep alive session", [0, 1])
        device_distinct_emails_8w = st.number_input("Distinct device emails (8 weeks)", value=2)
        device_fraud_count = st.number_input("Device fraud count", value=0)
        month = st.number_input("Month", min_value=0, max_value=12, value=1)

    submitted = st.form_submit_button("Analyze application", type="primary", use_container_width=True)

if submitted:
    application = {
        "income": float(income),
        "name_email_similarity": float(name_email_similarity),
        "prev_address_months_count": int(prev_address_months_count),
        "current_address_months_count": int(current_address_months_count),
        "customer_age": int(customer_age),
        "days_since_request": float(days_since_request),
        "intended_balcon_amount": float(intended_balcon_amount),
        "payment_type": payment_type,
        "zip_count_4w": int(zip_count_4w),
        "velocity_6h": float(velocity_6h),
        "velocity_24h": float(velocity_24h),
        "velocity_4w": float(velocity_4w),
        "bank_branch_count_8w": int(bank_branch_count_8w),
        "date_of_birth_distinct_emails_4w": int(date_of_birth_distinct_emails_4w),
        "employment_status": employment_status,
        "credit_risk_score": int(credit_risk_score),
        "email_is_free": int(email_is_free),
        "housing_status": housing_status,
        "phone_home_valid": int(phone_home_valid),
        "phone_mobile_valid": int(phone_mobile_valid),
        "bank_months_count": int(bank_months_count),
        "has_other_cards": int(has_other_cards),
        "proposed_credit_limit": float(proposed_credit_limit),
        "foreign_request": int(foreign_request),
        "source": source,
        "session_length_in_minutes": float(session_length_in_minutes),
        "device_os": device_os,
        "keep_alive_session": int(keep_alive_session),
        "device_distinct_emails_8w": int(device_distinct_emails_8w),
        "device_fraud_count": int(device_fraud_count),
        "month": int(month),
    }

    with st.spinner("Sending application to Kafka and waiting for Spark MLlib prediction..."):
        try:
            result = send_and_wait(application)
            probability = float(result["fraud_probability"])
            decision = result["decision"]

            st.divider()
            st.subheader("Analysis result")
            metric1, metric2 = st.columns(2)
            metric1.metric("Decision", decision)
            metric2.metric("Fraud probability", f"{probability:.2%}")
            st.progress(min(max(probability, 0.0), 1.0))

            if decision == "Fraud":
                st.error("Potentially fraudulent application detected.")
            else:
                st.success("The model classified this application as normal.")

            st.caption(f"Request ID: {result.get('request_id', 'N/A')}")
            st.caption(f"Prediction time: {result.get('prediction_time', 'N/A')}")
        except Exception as exc:
            st.error(f"Prediction failed: {exc}")
            st.info(
                "Verify that Kafka is running, the fraud-results topic exists, "
                "and the Spark streaming consumer is active."
            )
