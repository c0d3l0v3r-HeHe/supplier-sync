//! Supplier wording -> TBO's form: room names, prices and terms, amenities. Same rules as system/core/{rooms,offers,enrich}.py.
use regex::Regex;
use serde_json::Value;
use std::sync::OnceLock;

use crate::matching::{f_of, s_of};

// ------------------------------------------------------------------ rooms
const CLASSES: [(&str, &str); 13] = [("junior suite", "Junior Suite"), ("jr ste", "Junior Suite"), ("suite", "Suite"), ("ste", "Suite"),
    ("standard", "Standard"), ("std", "Standard"), ("superior", "Superior"), ("sup", "Superior"), ("deluxe", "Deluxe"), ("dlx", "Deluxe"),
    ("premium", "Premium"), ("prem", "Premium"), ("executive", "Executive")];
const BEDS: [(&str, &str); 11] = [("king", "King"), ("kng", "King"), ("queen", "Queen"), ("qn", "Queen"), ("double", "Double"), ("dbl", "Double"),
    ("2 single beds", "Twin"), ("twin", "Twin"), ("twn", "Twin"), ("single beds", "Twin"), ("twin beds", "Twin")];
const VIEWS: [(&str, &str); 8] = [("sea", "Sea"), ("sv", "Sea"), ("city", "City"), ("cv", "City"), ("garden", "Garden"), ("gv", "Garden"),
    ("pool", "Pool"), ("pv", "Pool")];

#[derive(Clone, Debug, PartialEq)]
pub struct Room {
    pub cls: Option<&'static str>,
    pub beds: Vec<&'static str>,      // empty: the supplier did not say
    pub view: Option<&'static str>,   // None: not said; Some(""): known to have none
}

fn find(s: &str, table: &[(&'static str, &'static str)]) -> Option<&'static str> {
    table.iter().find(|(k, _)| s.contains(&format!(" {k} "))).map(|x| x.1)
}

/// `style`: whose wording it is. B writes queen beds as "Double" and often leaves the view out.
pub fn parse_room(name: &str, style: &str) -> Room {
    let clean: String = name.to_lowercase().chars().map(|c| if c.is_ascii_alphanumeric() { c } else { ' ' }).collect();
    let s = format!(" {} ", clean.split_whitespace().collect::<Vec<_>>().join(" "));
    let cls = find(&s, &CLASSES).or(if s.contains(" exec ") { Some("Executive") } else { None });
    let beds = match find(&s, &BEDS) {
        Some("Double") if style == "B" => vec!["Double", "Queen"],
        Some(b) => vec![b],
        None => vec![],
    };
    let view = find(&s, &VIEWS).or(if style == "B" { None } else { Some("") });
    Room { cls, beds, view }
}

/// TBO's wording: "Deluxe Room, 1 King Bed, Sea View".
pub fn room_name(r: &Room, original: &str) -> String {
    let Some(c) = r.cls else { return original.to_string() };
    let mut out = if c.ends_with("Suite") { c.to_string() } else { format!("{c} Room") };
    match r.beds.first() {
        Some(&"Twin") => out.push_str(", 2 Single Beds"),
        Some(b) => out.push_str(&format!(", 1 {b} Bed")),
        None => {}
    }
    if let Some(v) = r.view { if !v.is_empty() { out.push_str(&format!(", {v} View")); } }
    out
}

/// None: cannot be the same room type. Otherwise higher is better.
pub fn room_score(a: &Room, b: &Room) -> Option<f64> {
    if a.cls != b.cls { return None; }
    let mut s = 1.0;
    if !a.beds.is_empty() && !b.beds.is_empty() {
        if !a.beds.iter().any(|x| b.beds.contains(x)) { return None; }
        if a.beds.len() == 1 && b.beds.len() == 1 { s += 1.0; }
    }
    if let (Some(x), Some(y)) = (a.view, b.view) {
        if x != y { return None; }
        s += 1.0;
    }
    Some(s)
}

// ------------------------------------------------------------------ offers
const NIGHTS: f64 = 2.0;             // the stay every mock offer is quoted for
const HOTEL_TAX: f64 = 0.12;

fn fx(cur: &str) -> Option<f64> {
    Some(match cur { "INR" => 1.0, "USD" => 85.0, "AED" => 23.1, "THB" => 2.5, "SGD" => 65.0, "GBP" => 110.0, _ => return None })
}

pub struct Offer {
    pub id: String, pub room: String, pub sup: String, pub version: i32, pub raw: String, pub total_inr: Option<f64>, pub board: Option<String>,
    pub free_cancel_h: Option<i32>, pub pay_at_hotel: bool, pub available: bool, pub rooms_left: Option<i32>,
}

fn rx(cell: &'static OnceLock<Regex>, p: &str) -> &'static Regex { cell.get_or_init(|| Regex::new(p).unwrap()) }
fn num(re: &Regex, s: &str) -> Option<i32> { re.captures(s).and_then(|c| c[1].parse().ok()) }

fn free_cancel(t: &str) -> Option<i32> {
    static N: OnceLock<Regex> = OnceLock::new(); static A: OnceLock<Regex> = OnceLock::new();
    static B: OnceLock<Regex> = OnceLock::new(); static C: OnceLock<Regex> = OnceLock::new();
    if rx(&N, r"(?i)non[\s-]?ref").is_match(t) { return None; }
    num(rx(&A, r"(?i)free cancellation until (\d+) hours? before"), t)
        .or_else(|| num(rx(&B, r"(?i)refundable until (\d+) day"), t).map(|d| d * 24))
        .or_else(|| num(rx(&C, r"(?i)cxl (\d+)\s*hrs? prior"), t))
}

fn availability(t: &str) -> (bool, Option<i32>) {
    static A: OnceLock<Regex> = OnceLock::new(); static L: OnceLock<Regex> = OnceLock::new();
    let u = t.trim().to_uppercase();
    if ["SOLD OUT", "SOLD_OUT", "STOP SALE"].contains(&u.as_str()) { return (false, Some(0)); }
    if let Some(n) = num(rx(&A, r"^ALLOT\s+(\d+)"), &u) { return (n > 0, Some(n)); }
    if u.starts_with("AVAILABLE") { return (true, num(rx(&L, r"(\d+)\s+LEFT"), &u)); }
    (false, Some(0))
}

pub fn offer(e: &Value) -> Offer {
    let o = &e["offer"];
    let mut total = fx(&s_of(&o["currency"])).map(|r| f_of(&o["price"]) * r).filter(|x| x.is_finite());
    if s_of(&o["price_basis"]).to_lowercase().contains("night") { total = total.map(|x| x * NIGHTS); }
    if s_of(&o["taxes"]).to_lowercase().starts_with("excl") { total = total.map(|x| x * (1.0 + HOTEL_TAX)); }
    let board = match s_of(&o["board"]).trim().to_lowercase().as_str() {
        "room only" | "ro" => Some("RO"), "breakfast included" | "bb" | "bed & breakfast" | "bed and breakfast" => Some("BB"),
        "half board" | "hb" => Some("HB"), _ => None };
    let (available, rooms_left) = availability(&s_of(&o["availability"]));
    Offer {
        id: s_of(&e["offer_id"]), room: s_of(&e["room_listing_id"]), sup: s_of(&e["supplier"]), version: e["version"].as_i64().unwrap_or(0) as i32,
        raw: o.to_string(), total_inr: total, board: board.map(String::from), free_cancel_h: free_cancel(&s_of(&o["cancellation"])),
        pay_at_hotel: ["pay at property", "postpaid", "pah", "pay at hotel"].contains(&s_of(&o["payment"]).trim().to_lowercase().as_str()),
        available, rooms_left,
    }
}

// ------------------------------------------------------------------ amenities
/// Supplier text -> the catalogue's amenity, or None (unknown, or about the area rather than the hotel).
pub fn amenity(text: &str) -> Option<&'static str> {
    static RULES: OnceLock<(Regex, Vec<(&'static str, Regex)>)> = OnceLock::new();
    let (off_site, rules) = RULES.get_or_init(|| {
        let r = |n, p: &str| (n, Regex::new(p).unwrap());
        (Regex::new(r"nearby|near by|\bnear\b|away|walking distance|\bpublic\b|street|\d+\s?km").unwrap(), vec![
            r("Wifi", r"wi-?fi|wireless|internet"), r("Air conditioning", r"air.?con|\ba/?c\b"),
            r("Front desk 24h", r"24.?(h|hour|hr)|round.the.clock"), r("Ev charging", r"\bev\b|electric vehicle"),
            r("Parking", r"parking|car park"), r("Room service", r"room s(er)?v|in-room dining"), r("Restaurant", r"restaurant|dining"),
            r("Breakfast", r"breakfast|bkfst|brkfst"), r("Laundry", r"laundry|dry clean"), r("Pool", r"pool"), r("Bar", r"\bbar\b|lounge"),
            r("Gym", r"gym|fitness|health club"), r("Spa", r"\bspa\b|wellness|massage"), r("Airport shuttle", r"shuttle|airport transfer"),
            r("Business centre", r"business|meeting"), r("Kids club", r"kids'?\s?club|children'?s club"), r("Family rooms", r"family r"),
            r("Pet friendly", r"\bpets?\b"), r("Wheelchair access", r"wheelchair|accessible|disabled"), r("Beach access", r"beach")])
    });
    let t = text.to_lowercase();
    if off_site.is_match(&t) { return None; }
    rules.iter().find(|(_, re)| re.is_match(&t)).map(|x| x.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rooms_across_suppliers() {
        let a = parse_room("Deluxe Room, 1 King Bed, Sea View", "TBO");
        assert_eq!(room_score(&a, &parse_room("DLX KNG SV", "C")), Some(3.0));
        assert_eq!(room_score(&a, &parse_room("Deluxe King", "B")), Some(2.0));              // B left the view out
        assert_eq!(room_score(&a, &parse_room("DLX KNG", "C")), None);                       // C would have said so
        assert!(room_score(&parse_room("Suite, 1 Queen Bed", "A"), &parse_room("Suite Double", "B")).is_some());
        assert!(room_score(&parse_room("Suite, 1 Queen Bed", "A"), &parse_room("STE DBL", "C")).is_none());
        assert_eq!(parse_room("JR STE RM", "C").cls, Some("Junior Suite"));
        assert_eq!(room_name(&parse_room("EXEC TWN PV", "C"), ""), "Executive Room, 2 Single Beds, Pool View");
    }

    #[test]
    fn offers_in_one_form() {
        let o = offer(&json!({"offer_id": "O1", "room_listing_id": "B-1-R1", "supplier": "B", "version": 3, "offer": {"board": "HB", "price": 100.0,
            "currency": "USD", "price_basis": "per night", "taxes": "excluded", "cancellation": "Refundable until 3 day(s) prior to arrival",
            "payment": "prepaid", "availability": "SOLD_OUT"}}));
        assert!((o.total_inr.unwrap() - 100.0 * 85.0 * 2.0 * 1.12).abs() < 1e-6);
        assert_eq!((o.board.as_deref(), o.free_cancel_h, o.pay_at_hotel, o.available), (Some("HB"), Some(72), false, false));
        assert_eq!(availability("ALLOT 4"), (true, Some(4)));
        assert_eq!(availability("Available, 2 left"), (true, Some(2)));
    }

    #[test]
    fn amenities() {
        assert_eq!(amenity("Brkfst avail."), Some("Breakfast"));
        assert_eq!(amenity("Reception 24 hrs"), Some("Front desk 24h"));
        assert_eq!(amenity("Public pool nearby"), None);
    }
}
