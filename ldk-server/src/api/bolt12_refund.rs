// This file is Copyright its original authors, visible in version control
// history.
//
// This file is licensed under the Apache License, Version 2.0 <LICENSE-APACHE
// or http://opensource.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your option.
// You may not use this file except in accordance with one or both of these
// licenses.

use std::str::FromStr;
use std::sync::Arc;

use hex::DisplayHex;
use ldk_node::lightning::offers::refund::Refund;
use ldk_node::lightning::util::ser::Writeable;
use ldk_node::payment::{PaymentDirection, PaymentKind, PaymentStatus};
use ldk_node::Node;
use ldk_server_grpc::api::{
	Bolt12ReceiveRefundRequest, Bolt12ReceiveRefundResponse, Bolt12SendRefundRequest,
	Bolt12SendRefundResponse,
};

use crate::api::build_route_parameters_config_from_proto;
use crate::api::error::{LdkServerError, LdkServerErrorCode};
use crate::service::Context;

fn validate_refund_expiry(expiry_secs: u32) -> Result<(), LdkServerError> {
	if expiry_secs == 0 {
		return Err(LdkServerError::new(
			LdkServerErrorCode::InvalidRequestError,
			"Refund expiry must be greater than zero seconds",
		));
	}
	Ok(())
}

fn validate_refund_amount(amount_msat: u64) -> Result<(), LdkServerError> {
	if amount_msat == 0 {
		return Err(LdkServerError::new(
			LdkServerErrorCode::InvalidRequestError,
			"Refund amount must be greater than zero millisatoshis",
		));
	}
	Ok(())
}

fn parse_refund_string(refund: &str) -> Result<Refund, LdkServerError> {
	let trimmed = refund.trim();
	if trimmed.is_empty() {
		return Err(LdkServerError::new(
			LdkServerErrorCode::InvalidRequestError,
			"Refund string must not be empty",
		));
	}
	if !trimmed.starts_with("lnr") {
		return Err(LdkServerError::new(
			LdkServerErrorCode::InvalidRequestError,
			"Refund string must be a bech32-encoded BOLT12 refund (lnr1…)",
		));
	}
	Refund::from_str(trimmed).map_err(|_| ldk_node::NodeError::InvalidRefund.into())
}

fn ensure_refund_not_expired(refund: &Refund) -> Result<(), LdkServerError> {
	if refund.is_expired() {
		return Err(LdkServerError::new(
			LdkServerErrorCode::InvalidRequestError,
			"Refund has expired",
		));
	}
	Ok(())
}

fn find_outbound_refund_payment_id(node: &Node, amount_msat: u64) -> Option<String> {
	let Ok(page) = node.list_payments(None) else {
		return None;
	};
	page.payments.into_iter().rev().find_map(|payment| {
		if payment.direction != PaymentDirection::Outbound {
			return None;
		}
		if payment.status != PaymentStatus::Pending {
			return None;
		}
		if payment.amount_msat != Some(amount_msat) {
			return None;
		}
		match payment.kind {
			PaymentKind::Bolt12Refund { .. } => Some(payment.id.to_string()),
			_ => None,
		}
	})
}

fn find_inbound_refund_payment_id(node: &Node, payment_hash: &str) -> Option<String> {
	let Ok(page) = node.list_payments(None) else {
		return None;
	};
	page.payments.into_iter().rev().find_map(|payment| {
		if payment.direction != PaymentDirection::Inbound {
			return None;
		}
		let PaymentKind::Bolt12Refund { hash: Some(hash), .. } = payment.kind else {
			return None;
		};
		if hash.0.to_lower_hex_string() == payment_hash {
			Some(payment.id.to_string())
		} else {
			None
		}
	})
}

pub(crate) async fn handle_bolt12_send_refund_request(
	context: Arc<Context>, request: Bolt12SendRefundRequest,
) -> Result<Bolt12SendRefundResponse, LdkServerError> {
	validate_refund_expiry(request.expiry_secs)?;
	validate_refund_amount(request.amount_msat)?;
	let route_parameters = build_route_parameters_config_from_proto(request.route_parameters)?;
	let refund = context.node.bolt12_payment().initiate_refund(
		request.amount_msat,
		request.expiry_secs,
		request.quantity,
		request.payer_note,
		route_parameters,
	)?;

	let payment_id = find_outbound_refund_payment_id(&context.node, request.amount_msat);

	Ok(Bolt12SendRefundResponse { refund: refund.to_string(), payment_id })
}

pub(crate) async fn handle_bolt12_receive_refund_request(
	context: Arc<Context>, request: Bolt12ReceiveRefundRequest,
) -> Result<Bolt12ReceiveRefundResponse, LdkServerError> {
	let refund = parse_refund_string(&request.refund)?;
	ensure_refund_not_expired(&refund)?;
	let invoice = context.node.bolt12_payment().request_refund_payment(&refund)?;
	let payment_hash = invoice.payment_hash().0.to_lower_hex_string();
	let payment_id = find_inbound_refund_payment_id(&context.node, &payment_hash);
	let bolt12_invoice = invoice.encode().to_lower_hex_string();

	Ok(Bolt12ReceiveRefundResponse { payment_hash, bolt12_invoice, payment_id })
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn refund_expiry_must_be_positive() {
		let error = validate_refund_expiry(0).unwrap_err();
		assert_eq!(error.error_code, LdkServerErrorCode::InvalidRequestError);
		assert_eq!(error.message, "Refund expiry must be greater than zero seconds");
		assert!(validate_refund_expiry(1).is_ok());
	}

	#[test]
	fn refund_amount_must_be_positive() {
		let error = validate_refund_amount(0).unwrap_err();
		assert_eq!(error.error_code, LdkServerErrorCode::InvalidRequestError);
		assert!(validate_refund_amount(1).is_ok());
	}

	#[test]
	fn parse_refund_rejects_empty_and_invalid_strings() {
		for invalid in ["", "  ", "lnurl1example", "lnb1example"] {
			let error = parse_refund_string(invalid).unwrap_err();
			assert_eq!(error.error_code, LdkServerErrorCode::InvalidRequestError);
		}
	}

	#[test]
	fn parse_refund_rejects_malformed_bech32() {
		let error = parse_refund_string("lnr1badrefund").unwrap_err();
		assert_eq!(error.error_code, LdkServerErrorCode::InvalidRequestError);
	}

	#[test]
	fn parse_refund_trims_surrounding_whitespace() {
		let error = parse_refund_string("  lnr1badrefund  ").unwrap_err();
		assert_eq!(error.error_code, LdkServerErrorCode::InvalidRequestError);
	}
}
