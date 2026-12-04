//! EC2 handler group 1: metadata ops, tags, the VPC family, subnets.
//!
#![allow(
    clippy::format_in_format_args,
    clippy::type_complexity,
    clippy::if_same_then_else,
    clippy::single_match,
    clippy::map_identity
)]
//! XML shapes mirror moto's templates so botocore parses them identically.
//! Every handler acquires the (account, region) state write lock exactly
//! once via `with_state` and never re-acquires (deadlock rule).

#![allow(unused_variables)]

use super::state::{
    idhex, Ec2State, NaclEntry, NetworkAcl, Route, RouteTable, SecurityGroup, Simple, Subnet, Tags,
    Vpc,
};
use super::zones::ZONES;
use super::{ec2_error, ec2_xml, tags_xml, with_state, Params};
use crate::proto::xml_escape;
use crate::{Request, Response};
use std::fmt::Write as _;

type P = Params;

// ---------------------------------------------------------------------------
// Shared helpers (public: other handler groups use them too)
// ---------------------------------------------------------------------------

/// Parse request `Filter.*` entries into (name, values).
pub fn filters(params: &P) -> Vec<(String, Vec<String>)> {
    let mut out = Vec::new();
    for i in params.container_indices("Filter") {
        let name = params.sub("Filter", i, "Name").unwrap_or("").to_string();
        let values = params.sub_list("Filter", i, "Value");
        out.push((name, values));
    }
    out
}

/// moto's generic filter model: every filter must find a matching candidate.
pub fn filter_passes(
    fs: &[(String, Vec<String>)],
    mut candidates: impl FnMut(&str) -> Vec<String>,
) -> bool {
    for (name, values) in fs {
        let cands = candidates(name);
        if !values.iter().any(|v| cands.iter().any(|c| c == v)) {
            return false;
        }
    }
    true
}

/// Candidate values a resource's tags contribute for standard tag filters.
pub fn tag_candidates(tags: &[(String, String)], name: &str) -> Vec<String> {
    if name == "tag" {
        return tags
            .iter()
            .flat_map(|(k, v)| [k.clone(), v.clone()])
            .collect();
    }
    if name == "tag-key" {
        return tags.iter().map(|(k, _)| k.clone()).collect();
    }
    if name == "tag-value" {
        return tags.iter().map(|(_, v)| v.clone()).collect();
    }
    if let Some(key) = name.strip_prefix("tag:") {
        return tags
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .collect();
    }
    Vec::new()
}

/// `<return>true</return>` no-op response for `root` action.
pub fn ok_xml(root: &str) -> Response {
    ec2_xml(root, "<return>true</return>")
}

// ---------------------------------------------------------------------------
// Group-1 dispatch
// ---------------------------------------------------------------------------

pub fn route(req: &Request, params: &P) -> Response {
    match req.operation.as_str() {
        // Metadata
        "DescribeRegions" => describe_regions(req, params),
        "DescribeAvailabilityZones" => describe_availability_zones(req, params),
        "DescribeAccountAttributes" => describe_account_attributes(req, params),
        "DescribeIdFormat" => describe_id_format(req, params),
        "DescribeAggregateIdFormat" => describe_aggregate_id_format(req, params),

        // Tags
        "CreateTags" => create_tags(req, params),
        "DeleteTags" => delete_tags(req, params),
        "DescribeTags" => describe_tags(req, params),

        // VPC family
        "CreateVpc" => create_vpc(req, params),
        "DeleteVpc" => delete_vpc(req, params),
        "DescribeVpcs" => describe_vpcs(req, params),
        "DescribeVpcAttribute" => describe_vpc_attribute(req, params),
        "ModifyVpcAttribute" => modify_vpc_attribute(req, params),
        "CreateDefaultVpc" => create_default_vpc(req, params),
        "AssociateVpcCidrBlock" => associate_vpc_cidr_block(req, params),
        "DisassociateVpcCidrBlock" => disassociate_vpc_cidr_block(req, params),
        "ModifyVpcTenancy" => modify_vpc_tenancy(req, params),
        "EnableVpcClassicLink" => set_classic_link(req, params, true),
        "DisableVpcClassicLink" => set_classic_link(req, params, false),
        "DescribeVpcClassicLink" => describe_classic_link(req, params),
        "DescribeVpcClassicLinkDnsSupport" => describe_classic_link_dns(req, params),
        "GetEbsEncryptionByDefault" => ebs_encryption_default(req, params, None),
        "EnableEbsEncryptionByDefault" => ebs_encryption_default(req, params, Some(true)),
        "DisableEbsEncryptionByDefault" => ebs_encryption_default(req, params, Some(false)),
        "EnableVpcClassicLinkDnsSupport" => set_classic_link_dns(req, params, true),
        "DisableVpcClassicLinkDnsSupport" => set_classic_link_dns(req, params, false),
        "DescribeVpcBlockPublicAccessOptions" => vpc_bpa_options(req, params),
        "DescribeVpcBlockPublicAccessExclusions" => vpc_bpa_exclusions(req, params),
        "DeleteVpcBlockPublicAccessExclusion" => not_found_bpa(req, params),
        "CreateVpcBlockPublicAccessExclusion" => create_bpa_exclusion(req, params),
        "ModifyVpcBlockPublicAccessExclusion" => modify_bpa_exclusion(req, params),
        "PutVpcBlockPublicAccessExclusion" => not_found_bpa(req, params),
        "DescribeVpcEncryptionControls" => vpc_encryption_controls(req, params),

        // Subnets
        "CreateSubnet" => create_subnet(req, params),
        "DeleteSubnet" => delete_subnet(req, params),
        "DescribeSubnets" => describe_subnets(req, params),
        "CreateDefaultSubnet" => create_default_subnet(req, params),
        "ModifySubnetAttribute" => modify_subnet_attribute(req, params),
        "AssociateSubnetCidrBlock" => associate_subnet_cidr_block(req, params),
        "DisassociateSubnetCidrBlock" => disassociate_subnet_cidr_block(req, params),
        "CreateSubnetCidrReservation" => create_subnet_cidr_reservation(req, params),
        "DeleteSubnetCidrReservation" => delete_subnet_cidr_reservation(req, params),
        "GetSubnetCidrReservations" => get_subnet_cidr_reservations(req, params),

        _ => super::handlers_net::route(req, params),
    }
}

// ---------------------------------------------------------------------------
// Regions / AZs / account attributes / id formats
// ---------------------------------------------------------------------------

const REGIONS: &[&str] = &[
    "af-south-1",
    "ap-east-1",
    "ap-northeast-1",
    "ap-northeast-2",
    "ap-northeast-3",
    "ap-south-1",
    "ap-south-2",
    "ap-southeast-1",
    "ap-southeast-2",
    "ap-southeast-3",
    "ap-southeast-4",
    "ap-southeast-5",
    "ap-southeast-6",
    "ap-southeast-7",
    "ca-central-1",
    "ca-west-1",
    "cn-north-1",
    "cn-northwest-1",
    "eu-central-1",
    "eu-central-2",
    "eu-north-1",
    "eu-south-1",
    "eu-south-2",
    "eu-west-1",
    "eu-west-2",
    "eu-west-3",
    "il-central-1",
    "me-central-1",
    "me-south-1",
    "mx-central-1",
    "sa-east-1",
    "us-east-1",
    "us-east-2",
    "us-west-1",
    "us-west-2",
];

fn describe_regions(req: &Request, params: &P) -> Response {
    let wanted: Vec<String> = params
        .list("RegionName")
        .iter()
        .map(|s| s.to_string())
        .collect();
    let fs = filters(params);
    let mut body = String::new();
    for region in REGIONS {
        if !wanted.is_empty() && !wanted.iter().any(|w| w == region) {
            continue;
        }
        if !filter_passes(&fs, |f| tag_candidates(&[], f)) {
            continue;
        }
        let _ = write!(
            body,
            "<item><regionName>{}</regionName><regionEndpoint>{}.amazonaws.com</regionEndpoint></item>",
            xml_escape(region),
            xml_escape(region)
        );
    }
    ec2_xml(
        "DescribeRegionsResponse",
        &format!("<regionInfo>{}</regionInfo>", body),
    )
}

fn describe_availability_zones(req: &Request, params: &P) -> Response {
    let region = req.region.clone();
    let names: Vec<String> = params
        .list("ZoneName")
        .iter()
        .map(|s| s.to_string())
        .collect();
    let filterss = filters(params);
    let known: Vec<(&str, &str)> = super::azones::AZONES
        .iter()
        .filter(|(r, _, _)| r == &region)
        .map(|(_, n, z)| (*n, *z))
        .collect();
    let zones: Vec<(String, String)> = if known.is_empty() {
        let base = region.split('-').next().unwrap_or("az").replace("-", "");
        (0..6)
            .map(|i| {
                (
                    format!("{region}{}", char::from(b'a' + i as u8)),
                    format!("{base}{:02?}-az{}", i + 1, i + 1),
                )
            })
            .collect()
    } else {
        known
            .iter()
            .map(|(n, z)| (n.to_string(), z.to_string()))
            .collect()
    };
    let mut body = String::new();
    for (idx, (az, az_id)) in zones.iter().enumerate() {
        if !names.is_empty() && !names.iter().any(|n| n == az) {
            continue;
        }
        let az2 = az.clone();
        let region2 = region.clone();
        if !filter_passes(&filterss, move |f| match f {
            "zoneName" | "zone-name" => vec![az2.clone()],
            "region-name" => vec![region2.clone()],
            "zoneType" | "zone-type" => vec!["availability-zone".to_string()],
            "zoneState" | "zone-state" | "state" => vec!["available".to_string()],
            "zoneId" | "zone-id" => vec![az_id.to_string()],
            _ => Vec::new(),
        }) {
            continue;
        }
        let _ = idx;
        let _ = write!(
            body,
            "<item><regionName>{}</regionName><zoneName>{}</zoneName><zoneId>{}</zoneId><zoneState>available</zoneState><zoneType>availability-zone</zoneType><messages/></item>",
            xml_escape(&region),
            xml_escape(az),
            xml_escape(az_id)
        );
    }
    ec2_xml(
        "DescribeAvailabilityZonesResponse",
        &format!("<availabilityZoneInfo>{}</availabilityZoneInfo>", body),
    )
}

fn describe_account_attributes(req: &Request, params: &P) -> Response {
    ec2_xml(
        "DescribeAccountAttributesResponse",
        r#"<accountAttributeSet><item><attributeName>supported-platforms</attributeName><attributeValueSet><item><attributeValue>EC2</attributeValue></item><item><attributeValue>VPC</attributeValue></item></attributeValueSet></item><item><attributeName>default-vpc</attributeName><attributeValueSet><item><attributeValue>none</attributeValue></item></attributeValueSet></item><item><attributeName>vpc-max-security-groups-per-interface</attributeName><attributeValueSet><item><attributeValue>5</attributeValue></item></attributeValueSet></item><item><attributeName>max-elastic-ips</attributeName><attributeValueSet><item><attributeValue>5</attributeValue></item></attributeValueSet></item><item><attributeName>max-instances</attributeName><attributeValueSet><item><attributeValue>20</attributeValue></item></attributeValueSet></item><item><attributeName>vpc-max-elastic-ips</attributeName><attributeValueSet><item><attributeValue>5</attributeValue></item></attributeValueSet></item></accountAttributeSet>"#,
    )
}

fn describe_id_format(req: &Request, params: &P) -> Response {
    ec2_xml("DescribeIdFormatResponse", "<statusSet/>")
}

fn describe_aggregate_id_format(req: &Request, params: &P) -> Response {
    ec2_xml(
        "DescribeAggregateIdFormatResponse",
        "<result>true</result><longIds>true</longIds><OrganizationsWithLongIds/><OnBehalfOf/>",
    )
}

// ---------------------------------------------------------------------------
// Tags
// ---------------------------------------------------------------------------

/// One `resourceTags` entry in DescribeTags aggregate.
pub struct TagRow {
    pub id: String,
    pub kind: String,
    pub tags: Tags,
}

fn describe_tags(req: &Request, params: &P) -> Response {
    let fs = filters(params);
    let rows: Vec<(String, String, Tags)> = with_state(req, |state| state.all_tag_rows());
    let mut body = String::new();
    for (id, kind, tags) in &rows {
        for (k, v) in tags {
            let name = k.clone();
            let value = v.clone();
            if !filter_passes(&fs, move |f| match f {
                "resource-id" => vec![id.clone()],
                "resource-type" => vec![kind.clone()],
                "key" => vec![name.clone()],
                "value" => vec![value.clone()],
                t => tag_candidates(&[(name.clone(), value.clone())], t),
            }) {
                continue;
            }
            let _ = write!(
                body,
                "<item><resourceId>{}</resourceId><resourceType>{}</resourceType><key>{}</key><value>{}</value></item>",
                xml_escape(id),
                xml_escape(kind),
                xml_escape(k),
                xml_escape(v)
            );
        }
    }
    ec2_xml(
        "DescribeTagsResponse",
        &format!("<tagSet>{}</tagSet>", body),
    )
}

pub fn replace_tags(state: &mut Ec2State, ids: &[String], tags: &[(String, String)]) {
    for id in ids {
        let id: &str = id;
        if let Some(vpc) = state.vpcs.iter_mut().find(|v| v.id == id) {
            vpc.tags = replace_tag_list(&vpc.tags, tags);
        }
        if let Some(sub) = state.subnets.iter_mut().find(|v| v.id == id) {
            sub.tags = replace_tag_list(&sub.tags, tags);
        }
        if let Some(sg) = state.security_groups.iter_mut().find(|v| v.id == id) {
            sg.tags = replace_tag_list(&sg.tags, tags);
        }
        if let Some(rt) = state.route_tables.iter_mut().find(|v| v.id == id) {
            rt.tags = replace_tag_list(&rt.tags, tags);
        }
        if let Some(igw) = state.internet_gateways.iter_mut().find(|v| v.id == id) {
            igw.tags = replace_tag_list(&igw.tags, tags);
        }
        if let Some(nat) = state.nat_gateways.iter_mut().find(|v| v.id == id) {
            nat.tags = replace_tag_list(&nat.tags, tags);
        }
        if let Some(eip) = state.addresses.iter_mut().find(|v| v.allocation_id == id) {
            eip.tags = replace_tag_list(&eip.tags, tags);
        }
        if let Some(eni) = state.enis.iter_mut().find(|v| v.id == id) {
            eni.tags = replace_tag_list(&eni.tags, tags);
        }
        if let Some(v) = state.instances.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.images.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.volumes.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.snapshots.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.key_pairs.iter_mut().find(|v| v.name == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.placement_groups.iter_mut().find(|v| v.name == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.launch_templates.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.vpc_endpoints.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.vpc_endpoint_services.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.vpc_peerings.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.dhcp_options.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.network_acls.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.transit_gateways.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.tgw_attachments.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        if let Some(v) = state.tgw_route_tables.iter_mut().find(|v| v.id == id) {
            v.tags = replace_tag_list(&v.tags, tags);
        }
        for fam in state.simple.values_mut() {
            if let Some(v) = fam.iter_mut().find(|v| v.id == id) {
                v.tags = replace_tag_list(&v.tags, tags);
            }
        }
    }
}

pub fn replace_tag_list(existing: &Tags, new: &[(String, String)]) -> Tags {
    // TagSpecifications overwrite values for existing keys, keep others.
    let mut merged: Vec<(String, String)> = existing.clone();
    for (k, v) in new {
        if let Some(slot) = merged.iter_mut().find(|(ek, _)| ek == k) {
            slot.1 = v.clone();
        } else {
            merged.push((k.clone(), v.clone()));
        }
    }
    merged
}

fn remove_tags(state: &mut Ec2State, ids: &[String], tags: &[(String, String)]) {
    for id in ids {
        let id: &str = id;
        if let Some(vpc) = state.vpcs.iter_mut().find(|v| v.id == id) {
            vpc.tags
                .retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.subnets.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.security_groups.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.route_tables.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.internet_gateways.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.nat_gateways.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.addresses.iter_mut().find(|v| v.allocation_id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.enis.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.instances.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.images.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.volumes.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.snapshots.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.key_pairs.iter_mut().find(|v| v.name == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.placement_groups.iter_mut().find(|v| v.name == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.launch_templates.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.vpc_endpoints.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.vpc_endpoint_services.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.vpc_peerings.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.dhcp_options.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.network_acls.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.transit_gateways.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.tgw_attachments.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        if let Some(s) = state.tgw_route_tables.iter_mut().find(|v| v.id == id) {
            s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
        }
        for fam in state.simple.values_mut() {
            if let Some(s) = fam.iter_mut().find(|v| v.id == id) {
                s.tags.retain(|(k, _)| !tags.iter().any(|(tk, _)| tk == k));
            }
        }
    }
}

/// Parse `Tag.N.Key/Value` request params into a list.
pub fn wire_tags(params: &P) -> Tags {
    let mut out: Tags = Vec::new();
    for i in params.container_indices("Tag") {
        let k = params.sub("Tag", i, "Key").unwrap_or("").to_string();
        let v = params.sub("Tag", i, "Value").unwrap_or("").to_string();
        if !k.is_empty() {
            out.push((k, v));
        }
    }
    out
}

/// Tags from `TagSpecification(s).N.Tag.M.Key/Value` (RunInstances-style).
pub fn tag_spec_tags(params: &P) -> Tags {
    let mut out: Tags = Vec::new();
    // botocore flattens TagSpecifications with either a singular or plural
    // member name depending on the operation model — accept both wire forms.
    for fam in ["TagSpecification", "TagSpecifications"] {
        for i in params.container_indices(fam) {
            let base = format!("{}.{}.Tag", fam, i + 1);
            for t in params.container_indices(&base) {
                let k = params.sub(&base, t, "Key").unwrap_or("").to_string();
                let v = params.sub(&base, t, "Value").unwrap_or("").to_string();
                if !k.is_empty() {
                    out.push((k, v));
                }
            }
        }
    }
    out
}

fn create_tags(req: &Request, params: &P) -> Response {
    let ids: Vec<String> = params
        .list("ResourceId")
        .iter()
        .map(|s| s.to_string())
        .collect();
    let tags = wire_tags(params);
    with_state(req, move |state| {
        replace_tags(state, &ids, &tags);
        ok_xml("CreateTagsResponse")
    })
}

fn delete_tags(req: &Request, params: &P) -> Response {
    let ids: Vec<String> = params
        .list("ResourceId")
        .iter()
        .map(|s| s.to_string())
        .collect();
    let tags = wire_tags(params);
    with_state(req, move |state| {
        remove_tags(state, &ids, &tags);
        ok_xml("DeleteTagsResponse")
    })
}

// ---------------------------------------------------------------------------
// VPC family
// ---------------------------------------------------------------------------

pub fn vpc_fields(account: u64, v: &Vpc) -> String {
    let mut cidrs = format!(
        "<item><associationId>{}</associationId><cidrBlock>{}</cidrBlock><cidrBlockState><state>associated</state></cidrBlockState></item>",
        xml_escape(&v.cidr_assoc_id),
        xml_escape(&v.cidr)
    );
    for (assoc_id, cidr, state) in &v.extra_cidrs {
        let _ = write!(
            cidrs,
            "<item><associationId>{}</associationId><cidrBlock>{}</cidrBlock><cidrBlockState><state>{}</state></cidrBlockState></item>",
            xml_escape(assoc_id),
            xml_escape(cidr),
            xml_escape(state)
        );
    }
    format!(
        "<ownerId>{}</ownerId><instanceTenancy>{}</instanceTenancy><ipv6CidrBlockAssociationSet/><cidrBlockAssociationSet>{}</cidrBlockAssociationSet><isDefault>{}</isDefault>{}<vpcId>{}</vpcId><state>{}</state><cidrBlock>{}</cidrBlock><dhcpOptionsId>{}</dhcpOptionsId>",
        account,
        xml_escape(&v.tenancy),
        cidrs,
        v.is_default,
        tags_xml(&v.tags),
        xml_escape(&v.id),
        xml_escape(&v.state),
        xml_escape(&v.cidr),
        xml_escape(&v.dhcp_options_id)
    )
}
pub fn vpc_item(account: u64, v: &Vpc) -> String {
    format!("<item>{}</item>", vpc_fields(account, v))
}

fn require_vpc<'a>(state: &'a mut Ec2State, vpc_id: &str) -> Result<&'a mut Vpc, Response> {
    match state.vpcs.iter_mut().find(|v| v.id == vpc_id) {
        Some(v) => Ok(v),
        None => Err(ec2_error(
            400,
            "InvalidVpcID.NotFound",
            &format!("VpcID {} does not exist.", xml_escape(vpc_id)),
        )),
    }
}

fn create_vpc(req: &Request, params: &P) -> Response {
    let cidr = params.str("CidrBlock");
    if cidr.is_empty() {
        return ec2_error(
            400,
            "MissingParameter",
            "The request must contain the parameter CidrBlock",
        );
    }
    let tenancy = params.str("InstanceTenancy");
    let tenancy = if tenancy.is_empty() {
        "default".to_string()
    } else {
        tenancy
    };
    with_state(req, move |state| {
        let vpc_id = state.next_id("vpc");
        let assoc = state.next_id("vpc-cidr-assoc");
        let mine = tag_spec_tags(params);
        state.vpcs.push(Vpc {
            id: vpc_id.clone(),
            cidr: cidr.clone(),
            tenancy: tenancy.clone(),
            state: "available".into(),
            is_default: false,
            dhcp_options_id: "default".into(),
            cidr_assoc_id: assoc,
            // real AWS (and moto) default newer created VPCs to
            // enableDnsSupport=true (terraform's refresh then flips it,
            // producing drift on every plan after apply).
            enable_dns_support: true,
            enable_dns_hostnames: false,
            ..Default::default()
        });
        replace_tags(state, std::slice::from_ref(&vpc_id), &mine);
        // moto pairs a default security group with each new VPC.
        let sg = SecurityGroup {
            id: state.next_id("sg"),
            name: "default".into(),
            description: "default VPC security group".into(),
            vpc_id: vpc_id.clone(),
            owner_id: req.account.to_string(),
            ..Default::default()
        };
        state.security_groups.push(sg);
        // And a main route table. moto pairs a MAIN association with it
        // (association.main=true, no subnet) — the provider's
        // association waiter filters on association.main + vpc-id, so
        // the row must exist (moto's main_route_table_association).
        let rt_id = state.next_id("rtb");
        let main_assoc = state.next_id("rtbassoc");
        state.route_tables.push(RouteTable {
            id: rt_id,
            vpc_id: vpc_id.clone(),
            routes: vec![Route {
                destination: cidr.clone(),
                kind: "cidr".into(),
                target: Some("local".into()),
                state: "active".into(),
                origin: "CreateRouteTable".into(),
            }],
            associations: vec![(main_assoc, None, true)],
            ..Default::default()
        });
        // moto pairs a default network ACL with each new VPC.
        let acl_id = state.next_id("acl");
        state.network_acls.push(NetworkAcl {
            id: acl_id.clone(),
            vpc_id: vpc_id.clone(),
            is_default: true,
            entries: vec![NaclEntry {
                rule_number: 100,
                protocol: "-1".into(),
                rule_action: "allow".into(),
                egress: false,
                cidr: "0.0.0.0/0".into(),
                ..Default::default()
            }],
            ..Default::default()
        });
        let vpc = state.vpcs.last().unwrap().clone();
        ec2_xml(
            "CreateVpcResponse",
            &format!("<vpc>{}</vpc>", vpc_fields(req.account, &vpc)),
        )
    })
}

fn delete_vpc(req: &Request, params: &P) -> Response {
    let vpc_id = params.str("VpcId");
    with_state(req, move |state| {
        let pos = match state.vpcs.iter().position(|v| v.id == vpc_id) {
            Some(i) => i,
            None => return require_vpc(state, &vpc_id).err().unwrap(),
        };
        state.vpcs.remove(pos);
        state.subnets.retain(|s| s.vpc_id != vpc_id);
        state.security_groups.retain(|s| s.vpc_id != vpc_id);
        state.route_tables.retain(|s| s.vpc_id != vpc_id);
        state.network_acls.retain(|s| s.vpc_id != vpc_id);
        state
            .internet_gateways
            .retain(|g| !g.attachments.iter().any(|(v, _)| v == &vpc_id));
        ok_xml("DeleteVpcResponse")
    })
}

fn describe_vpcs(req: &Request, params: &P) -> Response {
    let ids: Vec<String> = params.list("VpcId").iter().map(|s| s.to_string()).collect();
    let fs = filters(params);
    with_state(req, move |state| {
        let account = req.account;
        let matches: Vec<(usize, Vpc)> = state
            .vpcs
            .iter()
            .enumerate()
            .filter(|(_, v)| ids.is_empty() || ids.iter().map(|s| s.as_str()).any(|s| s == v.id))
            .filter(|(_, v)| {
                let vpc_id = v.id.clone();
                filter_passes(&fs, |f| match f {
                    "vpc-id" => vec![vpc_id.clone()],
                    "cidr" | "cidr-block" => vec![v.cidr.clone()],
                    "owner-id" => vec![account.to_string()],
                    "state" => vec![v.state.clone()],
                    "dhcp-options-id" | "dhcpOptionsId" => vec![v.dhcp_options_id.clone()],
                    "is-default" | "isDefault" => vec![if v.is_default {
                        "true".to_string()
                    } else {
                        "false".to_string()
                    }],
                    "instance-tenancy" => vec![v.tenancy.clone()],
                    tagname => tag_candidates(&v.tags, f),
                })
            })
            .map(|(i, v)| (i, v.clone()))
            .collect();
        let items: Vec<String> = matches.iter().map(|(_, v)| vpc_item(account, v)).collect();
        ec2_xml(
            "DescribeVpcsResponse",
            &format!("<vpcSet>{}</vpcSet>", items.concat()),
        )
    })
}

fn vpc_attribute_response(root: &str, attr_xml: &str) -> Response {
    ec2_xml(root, attr_xml)
}

fn describe_vpc_attribute(req: &Request, params: &P) -> Response {
    let vpc_id = params.str("VpcId");
    let attr = params.str("Attribute");
    with_state(req, move |state| {
        let v = match require_vpc(state, &vpc_id) {
            Ok(v) => v,
            Err(e) => return e,
        };
        let enable_dns_support = v.enable_dns_support;
        let enable_dns_hostnames = v.enable_dns_hostnames;
        let network_address_usage_metrics = v.naive_metrics;
        match attr.as_str() {
            "enableDnsSupport" => vpc_attribute_response(
                "DescribeVpcAttributeResponse",
                &format!("<vpcId>{}</vpcId><enableDnsSupport><value>{}</value></enableDnsSupport>", xml_escape(&vpc_id), enable_dns_support),
            ),
            "enableDnsHostnames" => vpc_attribute_response(
                "DescribeVpcAttributeResponse",
                &format!("<vpcId>{}</vpcId><enableDnsHostnames><value>{}</value></enableDnsHostnames>", xml_escape(&vpc_id), enable_dns_hostnames),
            ),
            "enableNetworkAddressUsageMetrics" => vpc_attribute_response(
                "DescribeVpcAttributeResponse",
                &format!("<vpcId>{}</vpcId><enableNetworkAddressUsageMetrics><value>{}</value></enableNetworkAddressUsageMetrics>", xml_escape(&vpc_id), network_address_usage_metrics),
            ),
            other => ec2_error(400, "InvalidParameterValue", &format!("Value ({other}) for parameter attribute is invalid. Unknown attribute.")),
        }
    })
}

fn modify_vpc_attribute(req: &Request, params: &P) -> Response {
    let vpc_id = params.str("VpcId");
    let dns_support = params.bool("EnableDnsSupport.Value");
    let dns_hostnames = params.bool("EnableDnsHostnames.Value");
    let naive_metrics = params.bool("EnableNetworkAddressUsageMetrics.Value");
    with_state(req, move |state| {
        let pos = state.vpcs.iter().position(|v| v.id == vpc_id);
        let pos = match pos {
            Some(i) => i,
            None => return require_vpc(state, &vpc_id).err().unwrap(),
        };
        if let Some(b) = dns_support {
            state.vpcs[pos].enable_dns_support = b;
        }
        if let Some(b) = dns_hostnames {
            state.vpcs[pos].enable_dns_hostnames = b;
        }
        if let Some(b) = naive_metrics {
            state.vpcs[pos].naive_metrics = b;
        }
        ok_xml("ModifyVpcAttributeResponse")
    })
}

fn create_default_vpc(req: &Request, params: &P) -> Response {
    with_state(req, move |state| {
        if state.vpcs.iter().any(|v| v.is_default) {
            return ec2_error(
                400,
                "DefaultVpcAlreadyExists",
                "A Default VPC already exists for this account in this region.",
            );
        }
        // the visited flag is only a fast path for ensure_default_vpc; a
        // cleaned-up default VPC must not block recreation
        state.default_vpc_regions.remove(&req.region);
        state.ensure_default_vpc(&req.region, req.account);
        let vpc = state.vpcs.last().unwrap().clone();
        ec2_xml(
            "CreateDefaultVpcResponse",
            &format!("<vpc>{}</vpc>", vpc_fields(req.account, &vpc)),
        )
    })
}

fn associate_vpc_cidr_block(req: &Request, params: &P) -> Response {
    let vpc_id = params.str("VpcId");
    let mut cidr = params.str("CidrBlock");
    if cidr.is_empty() {
        cidr = params.str("Ipv6CidrBlock");
    }
    let is_ipv6 = params.has("Ipv6CidrBlock")
        || params
            .get("Ipv6NetmaskLength")
            .is_some_and(|v| !v.is_empty());
    with_state(req, move |state| {
        if require_vpc(state, &vpc_id).is_err() {
            return require_vpc(state, &vpc_id).err().unwrap();
        }
        let assoc_id = if is_ipv6 {
            state.next_id("ipv6-cidr-assoc")
        } else {
            state.next_id("vpc-cidr-assoc")
        };
        let pos = state.vpcs.iter().position(|v| v.id == vpc_id).unwrap_or(0);
        state.vpcs[pos]
            .extra_cidrs
            .push((assoc_id.clone(), cidr.clone(), "associated".into()));
        let vpc = state.vpcs[pos].clone();
        ec2_xml(
            "AssociateVpcCidrBlockResponse",
            &format!(
                "<cidrBlockAssociation><associationId>{}</associationId><cidrBlock>{}</cidrBlock><cidrBlockState><state>associated</state></cidrBlockState></cidrBlockAssociation>",
                xml_escape(&assoc_id),
                xml_escape(&cidr)
            ),
        )
    })
}

fn disassociate_vpc_cidr_block(req: &Request, params: &P) -> Response {
    let assoc_id = params.str("AssociationId");
    with_state(req, move |state| {
        let mut found: Option<(usize, (String, String, String))> = None;
        for (i, v) in state.vpcs.iter().enumerate() {
            if v.cidr_assoc_id == assoc_id {
                return ec2_error(
                    400,
                    "InvalidVpcCidrBlockAssociationID.NotFound",
                    &format!(
                        "The association ID '{}' does not exist",
                        xml_escape(&assoc_id)
                    ),
                );
            }
            if let Some(idx) = v.extra_cidrs.iter().position(|(a, _, _)| a == &assoc_id) {
                found = Some((i, v.extra_cidrs[idx].clone()));
                break;
            }
        }
        let (vpc_idx, (assoc_id, cidr, _)) = match found {
            Some(x) => x,
            None => {
                return ec2_error(
                    400,
                    "InvalidVpcCidrBlockAssociationID.NotFound",
                    &format!(
                        "The association ID '{}' does not exist",
                        xml_escape(&assoc_id)
                    ),
                )
            }
        };
        let mut extra = state.vpcs[vpc_idx].extra_cidrs.clone();
        extra.retain(|(a, _, _)| a != &assoc_id);
        state.vpcs[vpc_idx].extra_cidrs = extra;
        ec2_xml(
            "DisassociateVpcCidrBlockResponse",
            &format!(
                "<cidrBlockAssociation><associationId>{}</associationId><cidrBlock>{}</cidrBlock><cidrBlockState><state>disassociating</state></cidrBlockState></cidrBlockAssociation>",
                xml_escape(&assoc_id),
                xml_escape(&cidr)
            ),
        )
    })
}

fn modify_vpc_tenancy(req: &Request, params: &P) -> Response {
    ok_xml("ModifyVpcTenancyResponse")
}

fn set_classic_link(req: &Request, params: &P, enable: bool) -> Response {
    let vpc_id = params.str("VpcId");
    with_state(req, move |state| {
        if require_vpc(state, &vpc_id).is_err() {
            return require_vpc(state, &vpc_id).err().unwrap();
        }
        let pos = state.vpcs.iter().position(|v| v.id == vpc_id).unwrap_or(0);
        state.vpcs[pos].classic_link = enable;
        ec2_xml(
            "VpcClassicLinkResponse",
            &format!(
                "<vpcId>{}</vpcId><return>{}</return>",
                xml_escape(&vpc_id),
                enable
            ),
        )
    })
}

fn describe_classic_link(req: &Request, params: &P) -> Response {
    let ids: Vec<String> = params.list("VpcId").iter().map(|s| s.to_string()).collect();
    let fs = filters(params);
    with_state(req, move |state| {
        let account = req.account;
        let items: Vec<String> = state
            .vpcs
            .iter()
            .filter(|v| !v.classic_link)
            .filter(|v| ids.is_empty() || ids.iter().map(|s| s.as_str()).any(|s| s == v.id))
            .filter(|v| filter_passes(&fs, |f| tag_candidates(&v.tags, f)))
            .map(|v| vpc_item(account, v))
            .collect();
        ec2_xml(
            "DescribeVpcClassicLinkResponse",
            &format!("<vpcSet>{}</vpcSet>", items.concat()),
        )
    })
}

/// Get/Enable/DisableEbsEncryptionByDefault share one bool per scope.
fn ebs_encryption_default(req: &Request, params: &P, set: Option<bool>) -> Response {
    let _ = params;
    with_state(req, move |state| {
        let enabled = {
            let cur = state
                .simple
                .get("ebs-default")
                .and_then(|items| items.first())
                .and_then(|s| s.get("Enabled"))
                .map(|v| v == "true")
                .unwrap_or(false);
            match set {
                Some(v) => {
                    if let Some(items) = state.simple.get_mut("ebs-default") {
                        items.retain(|s| s.id != "global");
                    }
                    let mut s = Simple {
                        id: "global".to_string(),
                        kind: "ebs-default".to_string(),
                        ..Default::default()
                    };
                    s.set("Enabled", if v { "true" } else { "false" });
                    state
                        .simple
                        .entry("ebs-default".to_string())
                        .or_default()
                        .push(s);
                    v
                }
                None => cur,
            }
        };
        let root = match (set.is_none(), set) {
            (true, _) => "GetEbsEncryptionByDefaultResponse",
            (_, Some(true)) => "EnableEbsEncryptionByDefaultResponse",
            _ => "DisableEbsEncryptionByDefaultResponse",
        };
        ec2_xml(
            root,
            &format!(
                "<ebsEncryptionByDefault>{}</ebsEncryptionByDefault>",
                if enabled { "true" } else { "false" }
            ),
        )
    })
}

fn set_classic_link_dns(req: &Request, params: &P, enable: bool) -> Response {
    let vpc_id = params.str("VpcId");
    with_state(req, move |state| {
        if require_vpc(state, &vpc_id).is_err() {
            return require_vpc(state, &vpc_id).err().unwrap();
        }
        let pos = state.vpcs.iter().position(|v| v.id == vpc_id).unwrap_or(0);
        state.vpcs[pos].classic_link_dns = enable;
        ec2_xml(
            if enable {
                "EnableVpcClassicLinkDnsSupportResponse"
            } else {
                "DisableVpcClassicLinkDnsSupportResponse"
            },
            "<return>true</return>",
        )
    })
}

fn describe_classic_link_dns(req: &Request, params: &P) -> Response {
    let mut body = String::new();
    for id in params.list("VpcId") {
        let _ = write!(
            body,
            "<item><vpcId>{}</vpcId><classicLinkDnsSupported>false</classicLinkDnsSupport></item>",
            xml_escape(id)
        );
    }
    ec2_xml(
        "DescribeVpcClassicLinkDnsSupportResponse",
        &format!("<vpcs>{}</vpcs>", body),
    )
}

fn vpc_bpa_options(req: &Request, params: &P) -> Response {
    let mode = with_state(req, |state| {
        state
            .simple
            .get("vpc-bpa-options")
            .and_then(|items| items.first())
            .and_then(|s| s.get("InternetGatewayBlockMode"))
            .map(|s| s.to_string())
            .unwrap_or_else(|| "off".to_string())
    });
    let _ = params;
    ec2_xml(
        "DescribeVpcBlockPublicAccessOptionsResponse",
        &format!(
            "<vpcBlockPublicAccessOptions><internetGatewayBlockMode>{}</internetGatewayBlockMode><lastUpdateTimestamp>{}</lastUpdateTimestamp></vpcBlockPublicAccessOptions>",
            xml_escape(&mode),
            super::now_iso()
        ),
    )
}

fn vpc_bpa_exclusions(req: &Request, params: &P) -> Response {
    let ids = super::handlers_misc::ids_of(params, "ExclusionId");
    let mut items = String::new();
    with_state(req, |state| {
        if let Some(rows) = state.simple.get("vpc-bpa-exclusion").cloned() {
            for s in &rows {
                if !ids.is_empty() && !ids.contains(&s.id) {
                    continue;
                }
                items.push_str(&format!(
                    "<item><exclusionId>{id}</exclusionId><internetGatewayExclusionMode>{mode}</internetGatewayExclusionMode><reason></reason>{arn}<state>create-complete</state><lastUpdateTimestamp>{ts}</lastUpdateTimestamp>{tags}</item>",
                    id = xml_escape(&s.id),
                    mode = xml_escape(s.get("InternetGatewayExclusionMode").unwrap_or("allow-bidirectional")),
                    arn = match s.get("ResourceArn").unwrap_or_default() {
                        "" => String::new(),
                        a => format!("<resourceArn>{}</resourceArn>", xml_escape(a)),
                    },
                    ts = s.get("LastUpdateTimestamp").unwrap_or(""),
                    tags = tags_xml(&s.tags),
                ));
            }
        }
    });
    ec2_xml(
        "DescribeVpcBlockPublicAccessExclusionsResponse",
        &format!("<exclusions>{items}</exclusions><nextToken/>"),
    )
}

/// CreateVpcBlockPublicAccessExclusion — stores a modeled exclusion record.
fn create_bpa_exclusion(req: &Request, params: &P) -> Response {
    let mode = params.str("InternetGatewayExclusionMode");
    let arn = params.str("ResourceArn");
    with_state(req, move |state| {
        let id = format!("vpc-bpe-{}", super::state::idhex::hex17());
        let tags = super::handlers::wire_tags(params);
        let mut s = Simple {
            id: id.clone(),
            kind: "vpc-bpa-exclusion".to_string(),
            tags,
            ..Default::default()
        };
        let resolved_mode = if mode.is_empty() {
            "allow-bidirectional".to_string()
        } else {
            mode
        };
        s.set("ExclusionId", id.clone());
        s.set("InternetGatewayExclusionMode", resolved_mode.clone());
        let saved_ts = super::now_iso();
        let s_ts = saved_ts.clone();
        let s_mode = resolved_mode.clone();
        s.set("ResourceArn", arn.clone());
        s.set("State", "create-complete");
        s.set("LastUpdateTimestamp", saved_ts);
        state
            .simple
            .entry("vpc-bpa-exclusion".to_string())
            .or_default()
            .push(s);
        let saved_mode = s_mode.clone();
        let saved_ts = s_ts.clone();
        ec2_xml(
            "CreateVpcBlockPublicAccessExclusionResponse",
            &format!(
                "<exclusion><exclusionId>{id}</exclusionId><internetGatewayExclusionMode>{mode}</internetGatewayExclusionMode><state>create-complete</state><lastUpdateTimestamp>{ts}</lastUpdateTimestamp>{arnw}<tagSet/></exclusion>",
                id = xml_escape(&id),
                mode = xml_escape(&saved_mode),
                ts = saved_ts,
                arnw = match arn.is_empty() {
                    true => String::new(),
                    false => format!("<resourceArn>{}</resourceArn>", xml_escape(&arn)),
                },
            ),
        )
    })
}

/// Mirror of real-AWS's VPC validation: the exclusion's ResourceArn must
/// reference a VPC/Subnet this twin knows (non-empty ARN ids only).
fn arn_typed_vpc(state: &Ec2State, arn: &str) -> Option<bool> {
    let resource = arn.split('/').nth(1)?;
    Some(state.vpcs.iter().any(|v| v.id == resource))
}

fn modify_bpa_exclusion(req: &Request, params: &P) -> Response {
    let id = params.str("ExclusionId");
    let mode = params.str("InternetGatewayExclusionMode");
    with_state(req, move |state| {
        let mut found = false;
        if let Some(items) = state.simple.get_mut("vpc-bpa-exclusion") {
            for s in items.iter_mut() {
                if s.id == id {
                    if !mode.is_empty() {
                        s.set("InternetGatewayExclusionMode", &mode);
                    }
                    s.set("LastUpdateTimestamp", super::now_iso());
                    found = true;
                    break;
                }
            }
        }
        if !found {
            // no nested with_state here (the write lease is already held)
            return ec2_error(
                400,
                "InvalidVpcBlockPublicAccessExclusionId.NotFound",
                "The VPC Block Public Access exclusion ID does not exist.",
            );
        }
        ec2_xml(
            "ModifyVpcBlockPublicAccessExclusionResponse",
            &format!(
                "<exclusion><exclusionId>{id}</exclusionId><internetGatewayExclusionMode>{mode}</internetGatewayExclusionMode><state>update-complete</state></exclusion>",
                id = xml_escape(&id),
                mode = xml_escape(if mode.is_empty() { "allow-bidirectional" } else { &mode })
            ),
        )
    })
}

fn not_found_bpa(req: &Request, params: &P) -> Response {
    let id = params.str("ExclusionId");
    with_state(req, move |state| {
        let mut removed = false;
        if let Some(items) = state.simple.get_mut("vpc-bpa-exclusion") {
            let before = items.len();
            items.retain(|s| s.id != id);
            removed = items.len() != before;
        }
        if removed {
            return ec2_xml(
                "DeleteVpcBlockPublicAccessExclusionResponse",
                "<exclusion><state>delete-complete</state></exclusion>",
            );
        }
        ec2_error(
            400,
            "InvalidVpcBlockPublicAccessExclusionId.NotFound",
            "The VPC Block Public Access exclusion ID does not exist.",
        )
    })
}

fn vpc_encryption_controls(req: &Request, params: &P) -> Response {
    ec2_xml(
        "DescribeVpcEncryptionControlsResponse",
        "<vpcEncryptionControls/><nextToken/>",
    )
}

// ---------------------------------------------------------------------------
// Subnets
// ---------------------------------------------------------------------------

pub fn subnet_fields(region: &str, account: u64, s: &Subnet) -> String {
    let mut available_ips: i64 = 251;
    if let Some(bits_str) = s.cidr.split('/').nth(1) {
        if let Ok(bits) = bits_str.parse::<i64>() {
            if (16..=32).contains(&bits) {
                available_ips = (1i64 << (32 - bits).min(20)) - 5;
            }
        }
    }
    let mut ipv6_set = String::new();
    for (assoc, cidr6) in &s.ipv6_assocs {
        let _ = write!(
            ipv6_set,
            "<item><associationId>{}</associationId><ipv6CidrBlock>{}</ipv6CidrBlock><cidrBlockState><state>associated</state></cidrBlockState></item>",
            xml_escape(assoc),
            xml_escape(cidr6)
        );
    }
    let has_ipv6 = !ipv6_set.is_empty();
    format!(
        "<availabilityZoneId>{}</availabilityZoneId><ownerId>{}</ownerId><assignIpv6AddressOnCreation>{}</assignIpv6AddressOnCreation><ipv6CidrBlockAssociationSet>{}</ipv6CidrBlockAssociationSet>{}<subnetArn>arn:aws:ec2:{}:{}:subnet/{}</subnetArn><ipv6Native>false</ipv6Native><subnetId>{}</subnetId><state>{}</state><vpcId>{}</vpcId><cidrBlock>{}</cidrBlock><availableIpAddressCount>{}</availableIpAddressCount><availabilityZone>{}</availabilityZone><defaultForAz>{}</defaultForAz><mapPublicIpOnLaunch>{}</mapPublicIpOnLaunch><privateDnsNameOptionsOnLaunch><hostnameType>ip-name</hostnameType><enableResourceNameDnsARecord>false</enableResourceNameDnsARecord><enableResourceNameDnsAAAARecord>false</enableResourceNameDnsAAAARecord></privateDnsNameOptionsOnLaunch>{}{}",
        xml_escape(&s.availability_zone_id),
        account,
        has_ipv6,
        ipv6_set,
        tags_xml(&s.tags),
        xml_escape(region),
        account,
        xml_escape(&s.id),
        xml_escape(&s.id),
        xml_escape(&s.state),
        xml_escape(&s.vpc_id),
        xml_escape(&s.cidr),
        available_ips,
        xml_escape(&s.az),
        s.is_default,
        s.map_public_ip,
        if s.enable_dns64 { "<enableDns64>true</enableDns64>" } else { "" },
        if s.map_customer_owned_ip { "<mapCustomerOwnedIpOnLaunch>true</mapCustomerOwnedIpOnLaunch>" } else { "" }
    )
}

fn subnet_passes(fs: &[(String, Vec<String>)], s: &Subnet) -> bool {
    filter_passes(fs, move |f| subnet_cand(s, f))
}

pub fn subnet_item(region: &str, account: u64, s: &Subnet) -> String {
    format!("<item>{}</item>", subnet_fields(region, account, s))
}
fn require_subnet(state: &mut Ec2State, subnet_id: &str) -> Result<usize, Response> {
    match state.subnets.iter().position(|s| s.id == subnet_id) {
        Some(i) => Ok(i),
        None => Err(ec2_error(
            400,
            "InvalidSubnetID.NotFound",
            &format!("The subnet ID '{}' does not exist", xml_escape(subnet_id)),
        )),
    }
}

/// An IPv4 octet under CPython's ipaddress grammar: 1-3 decimal
/// digits, no sign, no leading zeros ("010", "+1" raise ValueError).
fn ipv4_octet(s: &str) -> Option<u8> {
    if s.is_empty() || s.len() > 3 || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if s.len() > 1 && s.starts_with('0') {
        return None;
    }
    s.parse().ok()
}

/// A CIDR string trimmed to the (network address, mask) its prefix
/// names — the fork parses with strict=False (subnets.py:538), so
/// host bits never reach the checks but survive in the raw CidrBlock
/// echo (the Subnet keeps the caller's string). A block without a
/// prefix parses as /32 (`IPv4Network('1.2.3.4')`); the mask accepts
/// leading zeros ('/024' parses as 24) but not signs (round-1: the
/// twin created '010.0.0.0/24' and '1.2.3.4/+24' where the fork
/// answers the cidrBlock parameter wording).
fn ipv4_cidr_parts(cidr: &str) -> Option<(u32, u32)> {
    let (ip, mask) = match cidr.split_once('/') {
        Some(v) => v,
        None => (cidr, "32"),
    };
    if !mask.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mask: u32 = mask.parse().ok()?;
    if mask > 32 {
        return None;
    }
    let mut octets = [0u8; 4];
    let mut i = 0;
    for o in ip.split('.') {
        let b = ipv4_octet(o)?;
        if i >= 4 {
            return None;
        }
        octets[i] = b;
        i += 1;
    }
    if i != 4 {
        return None;
    }
    let addr = (u32::from(octets[0]) << 24)
        | (u32::from(octets[1]) << 16)
        | (u32::from(octets[2]) << 8)
        | u32::from(octets[3]);
    if mask == 0 {
        return Some((0, 0));
    }
    Some((addr & (u32::MAX << (32 - mask)), u32::MAX << (32 - mask)))
}

/// Two IPv4 networks overlap iff each network address sits inside the
/// other's block (ipaddress.IPv4Network.overlaps).
fn cidr_overlaps((a1, m1): (u32, u32), (a2, m2): (u32, u32)) -> bool {
    (a1 & m2) == (a2 & m2) || (a2 & m1) == (a1 & m1)
}

fn ipv4_dotted(addr: u32) -> String {
    format!(
        "{}.{}.{}.{}",
        addr >> 24,
        (addr >> 16) & 0xff,
        (addr >> 8) & 0xff,
        addr & 0xff
    )
}

/// InvalidAvailabilityZoneError (exceptions.py:645-653): the joined
/// list covers EVERY zone in the global table, in table order; an
/// unknown AvailabilityZoneId prints the az value None.
fn az_invalid_error(az_name: Option<&str>) -> Response {
    let all: Vec<&str> = ZONES.iter().map(|(n, _)| *n).collect();
    let shown = az_name.unwrap_or("None").to_string();
    ec2_error(
        400,
        "InvalidParameterValue",
        &format!(
            "Value ({}) for parameter availabilityZone is invalid. Subnets can currently only be created in the following availability zones: {}.",
            xml_escape(&shown),
            xml_escape(&all.join(", "))
        ),
    )
}

fn create_subnet(req: &Request, params: &P) -> Response {
    let vpc_id = params.str("VpcId");
    let cidr = params.str("CidrBlock");
    let az_param = params.get("AvailabilityZone").map(|s| s.to_string());
    let azid_param = params.get("AvailabilityZoneId").map(|s| s.to_string());
    let ipv6 = params.get("Ipv6CidrBlock").map(|s| s.to_string());
    with_state(req, move |state| {
        if !state.vpcs.iter().any(|v| v.id == vpc_id) {
            // moto's get_vpc rides InvalidVpcID.NotFound with
            // "VpcID <id> does not exist." (live-probed) — the
            // twin-wide require_vpc template differs, so this path
            // answers its own shape.
            return ec2_error(
                400,
                "InvalidVpcID.NotFound",
                &format!("VpcID {} does not exist.", xml_escape(&vpc_id)),
            );
        }
        if cidr.is_empty() {
            return ec2_error(
                400,
                "MissingParameter",
                "The request must contain the parameter CidrBlock",
            );
        }
        // The fork validates the block for the VPC (subnets.py:530-557):
        // strict=False parse, then the block must sit inside a VPC CIDR
        // (InvalidSubnet.Range) and must not overlap an existing
        // subnet's block of the same VPC (InvalidSubnet.Conflict).
        let (net, mask) = match ipv4_cidr_parts(&cidr) {
            Some(v) => v,
            None => {
                return ec2_error(
                    400,
                    "InvalidParameterValue",
                    &format!(
                        "Value ({}) for parameter cidrBlock is invalid. This is not a valid CIDR block.",
                        xml_escape(&cidr)
                    ),
                );
            }
        };
        let vpc = state
            .vpcs
            .iter()
            .find(|v| v.id == vpc_id)
            .cloned()
            .unwrap_or_default();
        let mut in_vpc_range = ipv4_cidr_parts(&vpc.cidr)
            .map(|(vn, vm)| (net & vm) == vn && mask >= vm)
            .unwrap_or(false);
        for (_, extra, _) in &vpc.extra_cidrs {
            if let Some((vn, vm)) = ipv4_cidr_parts(extra) {
                // the block must sit inside one of the VPC's associated
                // IPv4 cidrs (moto's get_cidr_block_association_set)
                in_vpc_range |= (net & vm) == vn && mask >= vm;
            }
        }
        if !in_vpc_range {
            return ec2_error(
                400,
                "InvalidSubnet.Range",
                &format!("The CIDR '{}' is invalid.", xml_escape(&cidr)),
            );
        }
        for s in &state.subnets {
            if s.vpc_id != vpc_id {
                continue;
            }
            if let Some((sn, sm)) = ipv4_cidr_parts(&s.cidr) {
                if cidr_overlaps((net, mask), (sn, sm)) {
                    return ec2_error(
                        400,
                        "InvalidSubnet.Conflict",
                        &format!(
                            "The CIDR '{}' conflicts with another subnet",
                            xml_escape(&cidr)
                        ),
                    );
                }
            }
        }
        // The fork validates the AZ against the GLOBAL table by name
        // or id (subnets.py:566-592) and keys AZs to their bare
        // physical zone ids; unknown names answer
        // InvalidAvailabilityZoneError with the 117-part joined list
        // (an unknown AvailabilityZoneId reads "Value (None)").
        // AvailabilityZoneId-only creates resolve the zone's NAME for
        // the echo (use1-az4 → us-east-1d). The first subnet created
        // for an availability zone is the default and rides
        // map_public_ip_on_launch (subnets.py:560-564) — moto ignores
        // a caller MapPublicIpOnLaunch here.
        let zone: (String, String) = if let Some(az) = &az_param {
            match ZONES.iter().find(|(n, _)| *n == az.as_str()) {
                Some((n, i)) => ((*n).to_string(), (*i).to_string()),
                None => return az_invalid_error(Some(az)),
            }
        } else if let Some(azid) = &azid_param {
            match ZONES.iter().find(|(_, i)| *i == azid.as_str()) {
                Some((n, i)) => ((*n).to_string(), (*i).to_string()),
                None => return az_invalid_error(None),
            }
        } else {
            // the fork's response layer binds a RANDOM zone name for
            // unset az (responses/subnets.py:31-34); the twin answers
            // the deterministic {region}a (recorded oracledefect).
            let az = format!("{}a", req.region);
            match ZONES.iter().find(|(n, _)| *n == az.as_str()) {
                Some((n, i)) => ((*n).to_string(), (*i).to_string()),
                None => (az.clone(), String::new()),
            }
        };
        let (az, availability_zone_id) = zone;
        let default_for_az = !state.subnets.iter().any(|s| s.az == az);
        let subnet_id = state.next_id("subnet");
        let mine = tag_spec_tags(params);
        let mut subnet = Subnet {
            id: subnet_id.clone(),
            vpc_id: vpc_id.clone(),
            cidr: cidr.clone(),
            az: az.clone(),
            state: "available".into(),
            ipv6_cidr: ipv6.clone(),
            map_public_ip: default_for_az,
            availability_zone_id,
            is_default: default_for_az,
            ..Default::default()
        };
        subnet.ipv6_assocs = ipv6
            .map(|c| vec![(format!("subnet-cidr-assoc-{}", idhex::hex17()), c)])
            .unwrap_or_default();
        state.subnets.push(subnet);
        replace_tags(state, std::slice::from_ref(&subnet_id), &mine);
        // subnets associate with the vpc's default network ACL (moto).
        if let Some(acl) = state
            .network_acls
            .iter_mut()
            .find(|a| a.vpc_id == vpc_id && a.is_default)
        {
            acl.associations
                .push((format!("aclassoc-{}", idhex::hex17()), subnet_id.clone()));
        }
        let s = state
            .subnets
            .iter()
            .find(|s| s.id == subnet_id)
            .cloned()
            .unwrap_or_default();
        ec2_xml(
            "CreateSubnetResponse",
            &format!(
                "<subnet>{}</subnet>",
                subnet_fields(&req.region, req.account, &s)
            ),
        )
    })
}

fn subnet_cand(s: &Subnet, f: &str) -> Vec<String> {
    match f {
        "subnet-id" | "id" => vec![s.id.clone()],
        "vpc-id" => vec![s.vpc_id.clone()],
        "cidr" | "cidr-block" => vec![s.cidr.clone()],
        "state" => vec![s.state.clone()],
        "availability-zone" | "az" => vec![s.az.clone()],
        "default-for-az" => vec![if s.is_default {
            "true".to_string()
        } else {
            "false".to_string()
        }],
        "map-public-ip-on-launch" => vec![if s.map_public_ip {
            "true".to_string()
        } else {
            "false".to_string()
        }],
        "availability-zone-id" => vec![s.availability_zone_id.clone()],
        "subnet-arn" => vec![format!(
            "arn:aws:ec2:{}:{}:subnet/{}",
            "us-east-1", "acc", s.id
        )],
        t => tag_candidates(&s.tags, t),
    }
}

fn describe_subnets(req: &Request, params: &P) -> Response {
    let ids: Vec<String> = params
        .list("SubnetId")
        .iter()
        .map(|s| s.to_string())
        .collect();
    let fs = filters(params);
    with_state(req, move |state| {
        let account = req.account;
        let region = req.region.clone();
        // The fork's gate is len(ids) > len(matches) (subnets.py:
        // 620-624), so unknown ids raise and duplicate known ids raise
        // too (2 ids, 1 match); the raised name comes from a SET of
        // requested strings minus a set of Subnet objects — every
        // requested id survives that subtraction, so the fork names an
        // arbitrary requested id (PYTHONHASHSEED order). The twin
        // names the first unknown in request order, else the first
        // requested id (recorded divergence for multi-id mixes).
        if !ids.is_empty() {
            let mut found = std::collections::BTreeSet::new();
            for s in &state.subnets {
                if ids.contains(&s.id) {
                    found.insert(s.id.clone());
                }
            }
            if ids.len() > found.len() {
                let name = ids
                    .iter()
                    .find(|id| !state.subnets.iter().any(|s| s.id == **id))
                    .unwrap_or(&ids[0]);
                return ec2_error(
                    400,
                    "InvalidSubnetID.NotFound",
                    &format!("The subnet ID '{}' does not exist", xml_escape(name)),
                );
            }
        }
        let items: Vec<String> = state
            .subnets
            .iter()
            .filter(|s| ids.is_empty() || ids.contains(&s.id))
            .filter(|s| subnet_passes(&fs, s))
            .map(|s| subnet_item(&region, account, s))
            .collect();
        ec2_xml(
            "DescribeSubnetsResponse",
            &format!("<subnetSet>{}</subnetSet>", items.concat()),
        )
    })
}

fn delete_subnet(req: &Request, params: &P) -> Response {
    let subnet_id = params.str("SubnetId");
    with_state(req, move |state| {
        let pos = match require_subnet(state, &subnet_id) {
            Ok(i) => i,
            Err(e) => return e,
        };
        state.subnets.remove(pos);
        for a in state.network_acls.iter_mut() {
            a.associations.retain(|(_, sub)| sub != &subnet_id);
        }
        ok_xml("DeleteSubnetResponse")
    })
}

fn create_default_subnet(req: &Request, params: &P) -> Response {
    let az = params.str("AvailabilityZone");
    with_state(req, move |state| {
        // moto validates the AZ name against the global table in the
        // create_subnet walk (subnets.py:583) — the default path
        // reaches it with the caller's az.
        if ZONES.iter().all(|(n, _)| *n != az) {
            return az_invalid_error(Some(&az));
        }
        if state.vpcs.iter().all(|v| !v.is_default) {
            state.ensure_default_vpc(&req.region, req.account);
        }
        // The fork raises the already-exists wording FIRST, then the
        // default-vpc gate (subnets.py:497-506).
        if let Some(existing) = state.subnets.iter().find(|s| s.is_default && s.az == az) {
            return ec2_error(
                400,
                "DefaultSubnetAlreadyExistsInAvailabilityZone",
                &format!(
                    "'{}' is already the default subnet in {}.",
                    xml_escape(&existing.id),
                    xml_escape(&az)
                ),
            );
        }
        let default_vpc = state
            .vpcs
            .iter()
            .find(|&v| v.is_default)
            .cloned()
            .unwrap_or_default();
        if default_vpc.id.is_empty() {
            return ec2_error(
                400,
                "DefaultVpcDoesNotExist",
                "No default VPC exists for this account in this region.",
            );
        }
        // The fork's zone table carries the bare physical azid and the
        // /20 alloc rides len(default_subnets): the Nth /20 of the
        // default VPC's cidr (subnets.py:508-511).
        let availability_zone_id = ZONES
            .iter()
            .find(|(n, _)| *n == az)
            .map(|(_, i)| (*i).to_string())
            .unwrap_or_default();
        let default_count = state.subnets.iter().filter(|s| s.is_default).count();
        let cidr = if let Some((vn, vm)) = ipv4_cidr_parts(&default_vpc.cidr) {
            let prefix = 20u32;
            let stride = 1u32 << (32 - prefix);
            let addr = vn + (default_count as u32).saturating_mul(stride);
            format!("{}/{prefix}", ipv4_dotted(addr))
        } else {
            // unparseable default cidr keeps the old hard block
            "172.31.32.0/20".to_string()
        };
        // The fork's recreation walks the create_subnet chain, so the
        // allocated block still rides the overlap check against the
        // VPC's subnets (subnets.py:555-557) — once all six azs are
        // seeded the next ladder block already belongs to the f
        // default: the recreation 400s InvalidSubnet.Conflict.
        let (net, mask) = match ipv4_cidr_parts(&cidr) {
            Some(v) => v,
            None => (0, 0),
        };
        for s in &state.subnets {
            if s.vpc_id != default_vpc.id {
                continue;
            }
            if let Some((sn, sm)) = ipv4_cidr_parts(&s.cidr) {
                if cidr_overlaps((net, mask), (sn, sm)) {
                    return ec2_error(
                        400,
                        "InvalidSubnet.Conflict",
                        &format!(
                            "The CIDR '{}' conflicts with another subnet",
                            xml_escape(&cidr)
                        ),
                    );
                }
            }
        }
        let subnet_id = state.next_id("subnet");
        let subnet = Subnet {
            id: subnet_id.clone(),
            vpc_id: default_vpc.id.clone(),
            cidr,
            az: az.clone(),
            state: "available".into(),
            availability_zone_id,
            is_default: true,
            ..Default::default()
        };
        state.subnets.push(subnet.clone());
        ec2_xml(
            "CreateDefaultSubnetResponse",
            &format!(
                "<subnet>{}</subnet>",
                subnet_fields(&req.region, req.account, &subnet)
            ),
        )
    })
}

fn modify_subnet_attribute(req: &Request, params: &P) -> Response {
    let subnet_id = params.str("SubnetId");
    with_state(req, move |state| {
        let pos = match require_subnet(state, &subnet_id) {
            Ok(i) => i,
            Err(e) => return e,
        };
        let s = &mut state.subnets[pos];
        if let Some(b) = params.bool("MapPublicIpOnLaunch.Value") {
            s.map_public_ip = b;
        }
        if let Some(b) = params.bool("MapCustomerOwnedIpOnLaunch.Value") {
            s.map_customer_owned_ip = b;
        }
        if let Some(b) = params.bool("EnableDns64.Value") {
            s.enable_dns64 = b;
        }
        if let Some(b) = params.bool("EnableLniAtDeviceIndex.Value") {
            s.enable_lni_at_device_index = b;
        }
        if let Some(pool) = params.get("CustomerOwnedIpv4Pool") {
            s.customer_owned_ipv4_pool = pool.to_string();
        }
        ok_xml("ModifySubnetAttributeResponse")
    })
}

fn associate_subnet_cidr_block(req: &Request, params: &P) -> Response {
    let subnet_id = params.str("SubnetId");
    let cidr = params.str("Ipv6CidrBlock");
    with_state(req, move |state| {
        let pos = match require_subnet(state, &subnet_id) {
            Ok(i) => i,
            Err(e) => return e,
        };
        let assoc_id = state.next_id("subnet-cidr-assoc");
        state.subnets[pos].ipv6_cidr = Some(cidr.clone());
        state.subnets[pos]
            .ipv6_assocs
            .push((assoc_id.clone(), cidr.clone()));
        ec2_xml(
            "AssociateSubnetCidrBlockResponse",
            &format!("<associationId>{}</associationId>", xml_escape(&assoc_id)),
        )
    })
}

fn disassociate_subnet_cidr_block(req: &Request, params: &P) -> Response {
    let assoc_id = params.str("AssociationId");
    with_state(req, move |state| {
        for i in 0..state.subnets.len() {
            if state.subnets[i]
                .ipv6_assocs
                .iter()
                .any(|(a, _)| a == &assoc_id)
            {
                state.subnets[i].ipv6_assocs.retain(|(a, _)| a != &assoc_id);
                return ok_xml("DisassociateSubnetCidrBlockResponse");
            }
        }
        ec2_error(
            400,
            "InvalidSubnetCidrBlockAssociationID.NotFound",
            &format!(
                "The association ID '{}' does not exist",
                xml_escape(&assoc_id)
            ),
        )
    })
}

fn create_subnet_cidr_reservation(req: &Request, params: &P) -> Response {
    let subnet_id = params.str("SubnetId");
    let cidr = params.str("Cidr");
    let rtype = params.str("ReservationType");
    with_state(req, move |state| {
        let pos = match require_subnet(state, &subnet_id) {
            Ok(i) => i,
            Err(e) => return e,
        };
        let reservation_id = state.next_id("scr");
        state.subnets[pos].cidr_reservations.push((
            reservation_id.clone(),
            cidr.clone(),
            rtype.clone(),
        ));
        ec2_xml(
            "CreateSubnetCidrReservationResponse",
            &format!(
                "<subnetCidrReservation><subnetCidrReservationId>{}</subnetCidrReservationId><subnetId>{}</subnetId><cidr>{}</cidr><reservationType>{}</reservationType></subnetCidrReservation>",
                xml_escape(&reservation_id),
                xml_escape(&subnet_id),
                xml_escape(&cidr),
                xml_escape(&rtype)
            ),
        )
    })
}

fn delete_subnet_cidr_reservation(req: &Request, params: &P) -> Response {
    let reserve_id = params.str("SubnetCidrReservationId");
    with_state(req, move |state| {
        for s in state.subnets.iter_mut() {
            let before = s.cidr_reservations.len();
            s.cidr_reservations.retain(|(id, _, _)| id != &reserve_id);
            if before != s.cidr_reservations.len() {
                return ok_xml("DeleteSubnetCidrReservationResponse");
            }
        }
        ec2_error(
            400,
            "InvalidSubnetCidrReservationId.NotFound",
            &format!(
                "The subnet CIDR reservation '{}' does not exist",
                xml_escape(&reserve_id)
            ),
        )
    })
}

fn get_subnet_cidr_reservations(req: &Request, params: &P) -> Response {
    let subnet_id = params.str("SubnetId");
    with_state(req, move |state| {
        let res = state
            .subnets
            .iter()
            .find(|s| s.id == subnet_id)
            .map(|s| s.cidr_reservations.clone())
            .unwrap_or_default();
        let mut body = String::new();
        for (id, cidr, rtype) in &res {
            let _ = write!(
                body,
                "<item><subnetCidrReservationId>{}</subnetCidrReservationId><subnetId>{}</subnetId><cidr>{}</cidr><reservationType>{}</reservationType></item>",
                xml_escape(id),
                xml_escape(&subnet_id),
                xml_escape(cidr),
                xml_escape(rtype)
            );
        }
        ec2_xml(
            "GetSubnetCidrReservationsResponse",
            &format!(
                "<subnetIpv4CidrReservationSet>{}</subnetIpv4CidrReservationSet><subnetIpv6CidrReservationSet/>",
                body
            ),
        )
    })
}
