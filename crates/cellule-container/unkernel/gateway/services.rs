// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{policy::Grant, GUEST, ROUTER};
use hickory_proto::{
    op::{Header, Message, MessageType, OpCode, ResponseCode},
    rr::{rdata::A, DNSClass, RData, Record, RecordType},
    serialize::binary::{BinDecodable, BinDecoder},
};
use smoltcp::wire::{DhcpMessageType, DhcpPacket, DhcpRepr, EthernetAddress};
use std::net::Ipv4Addr;

pub(super) fn dhcp(mac: EthernetAddress, data: &[u8]) -> Option<(Vec<u8>, bool)> {
    let packet = DhcpPacket::new_checked(data).ok()?;
    let req = DhcpRepr::parse(&packet).ok()?;
    if req.client_hardware_address != mac
        || !req.relay_agent_ip.is_unspecified()
        || req.server_identifier.is_some_and(|ip| ip != ROUTER)
    {
        return None;
    }
    let kind = match req.message_type {
        DhcpMessageType::Discover => DhcpMessageType::Offer,
        DhcpMessageType::Request if req.requested_ip.unwrap_or(req.client_ip) == GUEST => {
            DhcpMessageType::Ack
        }
        _ => return None,
    };
    let response = DhcpRepr {
        message_type: kind,
        transaction_id: req.transaction_id,
        secs: 0,
        client_hardware_address: mac,
        client_ip: Ipv4Addr::UNSPECIFIED,
        your_ip: GUEST,
        server_ip: ROUTER,
        router: Some(ROUTER),
        subnet_mask: Some(Ipv4Addr::new(255, 255, 255, 0)),
        relay_agent_ip: Ipv4Addr::UNSPECIFIED,
        broadcast: true,
        requested_ip: None,
        client_identifier: None,
        server_identifier: Some(ROUTER),
        parameter_request_list: None,
        dns_servers: Some([ROUTER].into_iter().collect()),
        max_size: None,
        lease_duration: Some(86400),
        renew_duration: None,
        rebind_duration: None,
        additional_options: &[],
    };
    let mut bytes = vec![0; response.buffer_len().max(300)];
    response
        .emit(&mut DhcpPacket::new_unchecked(&mut bytes[..]))
        .ok()?;
    Some((bytes, kind == DhcpMessageType::Ack))
}

// No recursive forwarding. Even a successful answer names a synthetic address
// whose transport and port must independently match an operator pin.
pub(super) fn dns(grant: &Grant, data: &[u8]) -> Option<Vec<u8>> {
    grant.count(|s| s.dns_queries += 1);
    let header = Header::read(&mut BinDecoder::new(data)).ok()?;
    if header.counts.queries != 1
        || header.counts.answers != 0
        || header.counts.authorities != 0
        || header.counts.additionals > 1
        || header.metadata.message_type != MessageType::Query
        || header.metadata.op_code != OpCode::Query
        || header.metadata.truncation
    {
        return None;
    }
    let mut decoder = BinDecoder::new(data);
    let query = Message::read(&mut decoder).ok()?;
    if !decoder.is_empty() || !query.additionals.is_empty() || query.signature.is_some() {
        return None;
    }
    let question = query.queries.first()?;
    let mut answer = Message::response(header.metadata.id, OpCode::Query);
    answer.metadata.recursion_desired = header.metadata.recursion_desired;
    answer.queries.push(question.clone());
    let ip = cellule_egress::Host::parse(&question.name().to_ascii())
        .ok()
        .and_then(|name| grant.resolve(name.as_str()));
    match (ip, question.query_class(), question.query_type()) {
        (Some((ip, ttl)), DNSClass::IN, RecordType::A) => answer.answers.push(Record::from_rdata(
            question.name().clone(),
            ttl,
            RData::A(A(ip)),
        )),
        (Some(_), DNSClass::IN, RecordType::AAAA) => {}
        _ => {
            grant.count(|s| s.denied += 1);
            answer.metadata.response_code = ResponseCode::NXDomain;
        }
    }
    let bytes = answer.to_vec().ok()?;
    (bytes.len() <= 512).then_some(bytes)
}
