import { DataSubmitted, DataGroupHeartBeat } from "../generated/PropertyDataConsensus/PropertyDataConsensus"
import { Property, PropertyLabelPair, LabelCounter, PropertySubmitterPair, SubmitterLabelCounter, SubmitterCountyPair, SubmitterCountyCounter, CountyCounter, SubmitterCountyLabelPair, SubmitterCountyLabelCounter, IPFSContentStatus } from "../generated/schema"
import { ipfs, json, Bytes, log, BigInt, BigDecimal, JSONValueKind } from "@graphprotocol/graph-ts"
import { ethereum } from "@graphprotocol/graph-ts"

// Base32 RFC4648 alphabet (lowercase variant used by CID)
const BASE32_ALPHABET = "abcdefghijklmnopqrstuvwxyz234567";

// Function to encode bytes to base32 (RFC4648 implementation)
function encodeBase32(data: Uint8Array): string {
  let output = "";
  let bits = 0;
  let value = 0;

  for (let i = 0; i < data.length; i++) {
    value = (value << 8) | data[i];
    bits += 8;

    while (bits >= 5) {
      output += BASE32_ALPHABET[(value >>> (bits - 5)) & 0x1f];
      bits -= 5;
    }
  }

  if (bits > 0) {
    output += BASE32_ALPHABET[(value << (5 - bits)) & 0x1f];
  }

  return output;
}

// Function to validate CID format
function isValidCID(cid: string): boolean {
  // Basic CID validation
  if (cid.length < 10) return false;

  // CID v0 starts with "Qm" and is 46 chars
  if (cid.startsWith("Qm") && cid.length == 46) return true;

  // CID v1 starts with "b" and is longer
  if (cid.startsWith("b") && cid.length > 50) return true;

  return false;
}

// Function to update IPFS content status tracking
function updateIPFSStatus(cid: string, success: boolean, contentLength: i32, timestamp: BigInt): void {
  let status = IPFSContentStatus.load(cid);

  if (!status) {
    status = new IPFSContentStatus(cid);
    status.cid = cid;
    status.successCount = 0;
    status.timeoutCount = 0;
    status.firstSeenTimestamp = timestamp;
  }

  status.lastAttemptTimestamp = timestamp;

  if (success) {
    status.status = "SUCCESS";
    status.successCount = status.successCount + 1;
    status.lastSuccessTimestamp = timestamp;
    status.contentLength = contentLength;
  } else {
    status.status = "TIMEOUT";
    status.timeoutCount = status.timeoutCount + 1;
  }

  status.save();
}


// Function to implement your CLI's cid-decode logic
function bytes32ToCID(dataHash: Bytes): string {
  // Step 1: hashBytes are already the SHA-256 digest (from ethers.getBytes(input))
  let hashBytes = dataHash;

  // Step 2: Create SHA-256 multihash (Digest.create(sha256.code, hashBytes))
  // SHA-256 code is 0x12, length is 32 (0x20)
  let multihash = new Uint8Array(34); // 2 bytes header + 32 bytes hash
  multihash[0] = 0x12; // sha256.code
  multihash[1] = 0x20; // 32 bytes length

  // Copy hash bytes
  for (let i = 0; i < 32; i++) {
    multihash[i + 2] = hashBytes[i];
  }

  // Step 3: Create CID v1 with raw codec (CID.create(1, 0x55, multihash))
  let cidData = new Uint8Array(36); // 1 byte version + 1 byte codec + 34 bytes multihash
  cidData[0] = 0x01; // CID version 1
  cidData[1] = 0x55; // raw codec (0x55)

  // Copy multihash
  for (let i = 0; i < 34; i++) {
    cidData[i + 2] = multihash[i];
  }

  // Step 4: Convert to base32 string (cid.toString())
  let base32String = encodeBase32(cidData);

  // Add 'b' prefix for base32 encoding
  return "b" + base32String;
}

// Function to extract county from County label's address chain
// dataHash CID -> property_has_address -> to -> county_name
function extractCountyFromCountyLabel(cid: string): string | null {
  log.info("🏠 Starting county extraction from County label for CID: {}", [cid])

  // Step 1: Fetch data from the CID (already fetched, but we need to re-parse)
  let data = ipfs.cat(cid)
  if (!data) {
    log.warning("⚠️ Failed to fetch data for CID: {}", [cid])
    return null
  }

  // Parse JSON to get relationships
  let jsonResult = json.try_fromBytes(data)
  if (jsonResult.isError) {
    log.warning("⚠️ Failed to parse JSON for CID: {}", [cid])
    return null
  }

  if (jsonResult.value.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ Data is not a JSON object for CID: {}", [cid])
    return null
  }

  let jsonObject = jsonResult.value.toObject()
  let relationshipsValue = jsonObject.get("relationships")
  if (!relationshipsValue || relationshipsValue.isNull()) {
    log.warning("⚠️ No relationships found in data for CID: {}", [cid])
    return null
  }

  if (relationshipsValue.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ Relationships is not an object for CID: {}", [cid])
    return null
  }

  let relationshipsObject = relationshipsValue.toObject()
  let addressValue = relationshipsObject.get("property_has_address")
  if (!addressValue || addressValue.isNull()) {
    log.warning("⚠️ No property_has_address found for CID: {}", [cid])
    return null
  }

  if (addressValue.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ property_has_address is not an object for CID: {}", [cid])
    return null
  }

  let addressObject = addressValue.toObject()
  let addressCidValue = addressObject.get("/")
  if (!addressCidValue || addressCidValue.isNull()) {
    log.warning("⚠️ No address CID found for CID: {}", [cid])
    return null
  }

  let addressCID = addressCidValue.toString()
  log.info("📍 Found property_has_address CID: {} for CID: {}", [addressCID, cid])

  // Step 2: Fetch address data
  let addressData = ipfs.cat(addressCID)
  if (!addressData) {
    log.warning("⚠️ Failed to fetch address data for CID: {}", [addressCID])
    return null
  }

  // Parse address JSON to get "to" CID
  let addressJson = json.try_fromBytes(addressData)
  if (addressJson.isError) {
    log.warning("⚠️ Failed to parse address JSON for CID: {}", [addressCID])
    return null
  }

  if (addressJson.value.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ Address data is not a JSON object for CID: {}", [addressCID])
    return null
  }

  let addressObject2 = addressJson.value.toObject()
  let toValue = addressObject2.get("to")
  if (!toValue || toValue.isNull()) {
    log.warning("⚠️ No 'to' field found in address data for CID: {}", [addressCID])
    return null
  }

  if (toValue.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ 'to' field is not an object for CID: {}", [addressCID])
    return null
  }

  let toObject = toValue.toObject()
  let toCidValue = toObject.get("/")
  if (!toCidValue || toCidValue.isNull()) {
    log.warning("⚠️ No 'to' CID found for address CID: {}", [addressCID])
    return null
  }

  let toCID = toCidValue.toString()
  log.info("🎯 Found 'to' CID: {} for address CID: {}", [toCID, addressCID])

  // Step 3: Fetch final address data containing county_name
  let finalData = ipfs.cat(toCID)
  if (!finalData) {
    log.warning("⚠️ Failed to fetch final address data for CID: {}", [toCID])
    return null
  }

  // Parse final JSON to get county_name
  let finalJson = json.try_fromBytes(finalData)
  if (finalJson.isError) {
    log.warning("⚠️ Failed to parse final address JSON for CID: {}", [toCID])
    return null
  }

  if (finalJson.value.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ Final address data is not a JSON object for CID: {}", [toCID])
    return null
  }

  let finalObject = finalJson.value.toObject()
  let countyValue = finalObject.get("county_name")
  if (!countyValue || countyValue.isNull()) {
    log.warning("⚠️ No county_name found in final address data for CID: {}", [toCID])
    return null
  }

  let county = countyValue.toString()
  log.info("✅ Successfully extracted county_name: '{}' from County label CID: {}", [county, cid])
  return county
}

// Function to extract county from Seed label's CID chain
// dataHash CID -> property_seed -> to -> county_jurisdiction
function extractCountyFromSeedLabel(cid: string): string | null {
  log.info("🌱 Starting county extraction from Seed label for CID: {}", [cid])

  // Step 1: Fetch data from the CID
  let data = ipfs.cat(cid)
  if (!data) {
    log.warning("⚠️ Failed to fetch data for CID: {}", [cid])
    return null
  }

  // Parse JSON to get relationships
  let jsonResult = json.try_fromBytes(data)
  if (jsonResult.isError) {
    log.warning("⚠️ Failed to parse JSON for CID: {}", [cid])
    return null
  }

  if (jsonResult.value.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ Data is not a JSON object for CID: {}", [cid])
    return null
  }

  let jsonObject = jsonResult.value.toObject()
  let relationshipsValue = jsonObject.get("relationships")
  if (!relationshipsValue || relationshipsValue.isNull()) {
    log.warning("⚠️ No relationships found in data for CID: {}", [cid])
    return null
  }

  if (relationshipsValue.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ Relationships is not an object for CID: {}", [cid])
    return null
  }

  let relationshipsObject = relationshipsValue.toObject()
  let propertySeedValue = relationshipsObject.get("property_seed")
  if (!propertySeedValue || propertySeedValue.isNull()) {
    log.warning("⚠️ No property_seed found in relationships for CID: {}", [cid])
    return null
  }

  if (propertySeedValue.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ Property_seed is not an object for CID: {}", [cid])
    return null
  }

  let propertySeedObject = propertySeedValue.toObject()
  let propertySeedCidValue = propertySeedObject.get("/")
  if (!propertySeedCidValue || propertySeedCidValue.isNull()) {
    log.warning("⚠️ No property_seed CID found for CID: {}", [cid])
    return null
  }

  let propertySeedCID = propertySeedCidValue.toString()
  log.info("📍 Found property_seed CID: {} for CID: {}", [propertySeedCID, cid])

  // Step 2: Fetch property_seed data
  let propertySeedData = ipfs.cat(propertySeedCID)
  if (!propertySeedData) {
    log.warning("⚠️ Failed to fetch property_seed data for CID: {}", [propertySeedCID])
    return null
  }

  // Parse property_seed JSON to get "to" CID
  let propertySeedJson = json.try_fromBytes(propertySeedData)
  if (propertySeedJson.isError) {
    log.warning("⚠️ Failed to parse property_seed JSON for CID: {}", [propertySeedCID])
    return null
  }

  // Check if property_seed JSON is an object
  if (propertySeedJson.value.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ Property_seed data is not a JSON object for CID: {}", [propertySeedCID])
    return null
  }

  let propertySeedObject2 = propertySeedJson.value.toObject()
  let toValue = propertySeedObject2.get("to")
  if (!toValue || toValue.isNull()) {
    log.warning("⚠️ No 'to' field found in property_seed data for CID: {}", [propertySeedCID])
    return null
  }

  // Check if 'to' value is an object
  if (toValue.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ 'to' field is not an object for CID: {}", [propertySeedCID])
    return null
  }

  let toObject = toValue.toObject()
  let toCidValue = toObject.get("/")
  if (!toCidValue || toCidValue.isNull()) {
    log.warning("⚠️ No 'to' CID found for property_seed CID: {}", [propertySeedCID])
    return null
  }

  let toCID = toCidValue.toString()
  log.info("🎯 Found 'to' CID: {} for property_seed CID: {}", [toCID, propertySeedCID])

  // Step 3: Fetch final data containing county_jurisdiction
  let finalData = ipfs.cat(toCID)
  if (!finalData) {
    log.warning("⚠️ Failed to fetch final data for CID: {}", [toCID])
    return null
  }

  // Parse final JSON to get county_jurisdiction
  let finalJson = json.try_fromBytes(finalData)
  if (finalJson.isError) {
    log.warning("⚠️ Failed to parse final JSON for CID: {}", [toCID])
    return null
  }

  // Check if final JSON is an object
  if (finalJson.value.kind != JSONValueKind.OBJECT) {
    log.warning("⚠️ Final data is not a JSON object for CID: {}", [toCID])
    return null
  }

  let finalObject = finalJson.value.toObject()
  let countyValue = finalObject.get("county_jurisdiction")
  if (!countyValue || countyValue.isNull()) {
    log.warning("⚠️ No county_jurisdiction found in final data for CID: {}", [toCID])
    return null
  }

  let county = countyValue.toString()
  log.info("✅ Successfully extracted county_jurisdiction: '{}' from Seed label CID: {}", [county, cid])
  return county
}

export function handleDataSubmitted(event: DataSubmitted): void {
  // Create a unique ID using transaction hash and log index
  let id = event.transaction.hash.toHexString() + "-" + event.logIndex.toString()

  let property = new Property(id)

  // Set property fields from event parameters
  property.propertyHash = event.params.propertyHash.toHexString()
  property.dataGroupHash = event.params.dataGroupHash.toHexString()
  property.submitter = event.params.submitter.toHexString()
  property.dataHash = event.params.dataHash.toHexString()

  // Set owner as the submitter (based on your requirements)
  property.owner = event.params.submitter.toHexString()

  // Try to decode dataHash and fetch from IPFS
  // Convert bytes32 dataHash back to CID using CLI logic
  let cid = bytes32ToCID(event.params.dataHash as Bytes)

  // Debug logging with enhanced CID analysis
  log.info("Processing dataHash: {}, converted to CID: {}", [event.params.dataHash.toHexString(), cid])
  log.info("🔍 CID Analysis - Length: {}, Prefix: {}, Version: {}", [
    cid.length.toString(),
    cid.substring(0, 10),
    cid.substring(0, 1)
  ]);

  // Validate CID before attempting fetch
  if (!isValidCID(cid)) {
    log.error("❌ Invalid CID format: {}", [cid]);
    property.dataContent = "INVALID_CID:" + cid;
    property.label = "INVALID_CID";
    property.ipfsStatus = "INVALID_CID";
  } else {
    // Fetch content from IPFS
    let ipfsResult = ipfs.cat(cid)

    if (ipfsResult) {
    log.info("✅ IPFS SUCCESS: CID {} - Length: {} - First 50 chars: {}", [
      cid,
      ipfsResult.length.toString(),
      ipfsResult.toString().substring(0, 50)
    ])
    property.dataContent = ipfsResult.toString()
    property.ipfsStatus = "SUCCESS"

    // Track IPFS success
    updateIPFSStatus(cid, true, ipfsResult.length, event.block.timestamp)

    // Try to parse as JSON and extract label
    let jsonResult = json.try_fromBytes(ipfsResult)
    if (!jsonResult.isError) {
      // Check if JSON is an object before calling toObject()
      if (jsonResult.value.kind == JSONValueKind.OBJECT) {
        let jsonObject = jsonResult.value.toObject()
        let labelValue = jsonObject.get("label")

        if (labelValue && !labelValue.isNull()) {
          property.label = labelValue.toString()
          log.info("✅ Successfully extracted label: '{}' for propertyHash: {}", [property.label!, property.propertyHash])
        } else {
          log.warning("⚠️ Label field not found in JSON for CID: {}", [cid])
          property.label = null
        }
      } else {
        log.warning("⚠️ IPFS content is not a JSON object for CID: {}", [cid])
        property.label = null
      }
    } else {
      log.error("❌ Failed to parse JSON from IPFS content for CID: {}", [cid])
      property.label = null
    }
  } else {
    // IPFS fetch failed - likely timeout
    log.error("❌ IPFS TIMEOUT: Failed to fetch CID: {} - Content exists but The Graph's IPFS node timed out", [cid])

    // Store the timeout info for debugging
    property.dataContent = "TIMEOUT:" + cid
    property.label = "TIMEOUT"
    property.ipfsStatus = "TIMEOUT"

    // Track IPFS timeout
    updateIPFSStatus(cid, false, 0, event.block.timestamp)

    // This allows you to identify timeouts in queries and potentially process them externally
    }
  }

  // Extract county based on the label type
  let county: string | null = null
  if (property.label == "Seed") {
    county = extractCountyFromSeedLabel(cid)
    if (county) {
      property.county = county
      log.info("✅ County extracted from Seed label: '{}' for dataHash: {}", [county, event.params.dataHash.toHexString()])
    }
  } else if (property.label == "County") {
    county = extractCountyFromCountyLabel(cid)
    if (county) {
      property.county = county
      log.info("✅ County extracted from County label: '{}' for dataHash: {}", [county, event.params.dataHash.toHexString()])
    }
  }

  if (!county) {
    property.county = null
    log.warning("⚠️ Failed to extract county for dataHash: {} with label: {} at block: {}", [
      event.params.dataHash.toHexString(),
      property.label ? property.label! : "null",
      event.block.number.toString()
    ])
  }

  // Set block and transaction information
  property.timestamp = event.block.timestamp
  property.blockNumber = event.block.number
  property.transactionHash = event.transaction.hash.toHexString()

  // Save the entity
  property.save()

  // Always track submitter's county counter per label (even if county extraction failed)
  let currentLabel = property.label && property.label!.length > 0 && property.label! != "TIMEOUT" ? property.label! : "Unknown"
  let submitterCounterId = property.submitter + "-" + currentLabel
  let submitterCounter = SubmitterCountyCounter.load(submitterCounterId)
  if (!submitterCounter) {
    submitterCounter = new SubmitterCountyCounter(submitterCounterId)
    submitterCounter.submitter = property.submitter
    submitterCounter.label = currentLabel
    submitterCounter.uniqueCounties = []
    submitterCounter.uniqueCountyCount = 0
    submitterCounter.totalPropertiesMined = 0
    submitterCounter.firstActivityTimestamp = event.block.timestamp
    submitterCounter.lastActivityTimestamp = event.block.timestamp
    submitterCounter.lastActivityBlockNumber = event.block.number
    submitterCounter.propertiesPerSecond = BigDecimal.fromString("0")
  }

  // Always increment totalPropertiesMined for unique properties (regardless of county success)
  let propertySubmitterLabelId = property.propertyHash + "-" + property.submitter + "-" + currentLabel
  let existingPair = PropertySubmitterPair.load(propertySubmitterLabelId)
  if (!existingPair) {
    // This is a new unique property for this submitter-label combination
    submitterCounter.totalPropertiesMined = submitterCounter.totalPropertiesMined + 1
  }

  // Only add county to list if county extraction was successful
  if (property.county && property.county!.length > 0) {
    let counties = submitterCounter.uniqueCounties
    let countyExists = false
    for (let i = 0; i < counties.length; i++) {
      if (counties[i] == property.county!) {
        countyExists = true
        break
      }
    }

    if (!countyExists) {
      counties.push(property.county!)
      submitterCounter.uniqueCounties = counties
      submitterCounter.uniqueCountyCount = counties.length
    }
  }

  // Always update timestamps and speed (regardless of county)
  submitterCounter.lastActivityTimestamp = event.block.timestamp
  submitterCounter.lastActivityBlockNumber = event.block.number

  // Calculate mining speed
  let currentTime = event.block.timestamp
  let timeElapsed = currentTime.minus(submitterCounter.firstActivityTimestamp)
  if (timeElapsed.gt(BigInt.fromI32(0))) {
    submitterCounter.propertiesPerSecond = BigInt.fromI32(submitterCounter.totalPropertiesMined).toBigDecimal().div(timeElapsed.toBigDecimal())
  }

  submitterCounter.save()

  // Track county information for mining leaderboard (only if county extracted successfully)
  if (property.county && property.county!.length > 0) {
    // Track unique (submitter, county) pairs for leaderboard
    let submitterCountyPairId = property.submitter + "-" + property.county!
    let submitterCountyPair = SubmitterCountyPair.load(submitterCountyPairId)

    if (!submitterCountyPair) {
      submitterCountyPair = new SubmitterCountyPair(submitterCountyPairId)
      submitterCountyPair.submitter = property.submitter
      submitterCountyPair.county = property.county!
      submitterCountyPair.firstSeenTimestamp = event.block.timestamp
      submitterCountyPair.firstSeenBlockNumber = event.block.number
      submitterCountyPair.save()

      log.info("New submitter-county pair: {} mined county: {}", [property.submitter, property.county!])
    }

    // Track county-label combinations if label exists and is not TIMEOUT
    if (property.label && property.label!.length > 0 && property.label! != "TIMEOUT") {
      let submitterCountyLabelId = property.submitter + "-" + property.county! + "-" + property.label!
      let submitterCountyLabelPair = SubmitterCountyLabelPair.load(submitterCountyLabelId)

      if (!submitterCountyLabelPair) {
        submitterCountyLabelPair = new SubmitterCountyLabelPair(submitterCountyLabelId)
        submitterCountyLabelPair.submitter = property.submitter
        submitterCountyLabelPair.county = property.county!
        submitterCountyLabelPair.label = property.label!
        submitterCountyLabelPair.firstSeenTimestamp = event.block.timestamp
        submitterCountyLabelPair.firstSeenBlockNumber = event.block.number
        submitterCountyLabelPair.save()

        log.info("New submitter-county-label combination from HeartBeat: {} mined {} in county {}", [
          property.submitter, property.label!, property.county!
        ])
      }

      // Update counter for this specific submitter-county-label combination
      let submitterCountyLabelCounter = SubmitterCountyLabelCounter.load(submitterCountyLabelId)
      if (!submitterCountyLabelCounter) {
        submitterCountyLabelCounter = new SubmitterCountyLabelCounter(submitterCountyLabelId)
        submitterCountyLabelCounter.submitter = property.submitter
        submitterCountyLabelCounter.county = property.county!
        submitterCountyLabelCounter.label = property.label!
        submitterCountyLabelCounter.propertiesMined = 0
        submitterCountyLabelCounter.lastActivityTimestamp = event.block.timestamp
        submitterCountyLabelCounter.lastActivityBlockNumber = event.block.number
      }

      submitterCountyLabelCounter.propertiesMined = submitterCountyLabelCounter.propertiesMined + 1
      submitterCountyLabelCounter.lastActivityTimestamp = event.block.timestamp
      submitterCountyLabelCounter.lastActivityBlockNumber = event.block.number
      submitterCountyLabelCounter.save()

      log.info("Updated county-label stats from HeartBeat: {} has {} {} properties in {}", [
        property.submitter,
        submitterCountyLabelCounter.propertiesMined.toString(),
        property.label!,
        property.county!
      ])
    }


    // Update county-specific counter
    let countyCounter = CountyCounter.load(property.county!)
    if (!countyCounter) {
      countyCounter = new CountyCounter(property.county!)
      countyCounter.county = property.county!
      countyCounter.uniquePropertiesCount = 0
    }

    countyCounter.uniquePropertiesCount = countyCounter.uniquePropertiesCount + 1
    countyCounter.save()

    log.info("Mining stats updated - submitter: {} county: {}", [
      property.submitter,
      property.county!
    ])
  }

  // Track unique (propertyHash, label) pairs if label exists and not TIMEOUT
  if (property.label && property.label!.length > 0 && property.label! != "TIMEOUT") {
    // Track unique (propertyHash, label) pairs if label exists
    let pairId = property.propertyHash + "-" + property.label!
    let pair = PropertyLabelPair.load(pairId)

    // Only create if this pair doesn't exist yet (deduplication)
    if (!pair) {
      pair = new PropertyLabelPair(pairId)
      pair.propertyHash = property.propertyHash
      pair.label = property.label!
      pair.firstSeenTimestamp = event.block.timestamp
      pair.firstSeenBlockNumber = event.block.number
      pair.save()

      // Update counter for this label
      let counter = LabelCounter.load(property.label!)
      if (!counter) {
        counter = new LabelCounter(property.label!)
        counter.label = property.label!
        counter.uniquePropertyCount = 0
      }

      counter.uniquePropertyCount = counter.uniquePropertyCount + 1
      counter.save()

      log.info("New unique pair created: {} for label: {}, total count: {}", [
        pairId,
        property.label!,
        counter.uniquePropertyCount.toString()
      ])
    }

    // Track unique (propertyHash, submitter, label) combinations
    let submitterPairId = property.propertyHash + "-" + property.submitter + "-" + property.label!
    let submitterPair = PropertySubmitterPair.load(submitterPairId)

    // Only create if this submitter-property-label combination doesn't exist yet
    if (!submitterPair) {
      submitterPair = new PropertySubmitterPair(submitterPairId)
      submitterPair.propertyHash = property.propertyHash
      submitterPair.submitter = property.submitter
      submitterPair.label = property.label!
      submitterPair.firstSeenTimestamp = event.block.timestamp
      submitterPair.firstSeenBlockNumber = event.block.number
      submitterPair.save()

      // Update counter for this submitter-label combination
      let submitterCounterId = property.submitter + "-" + property.label!
      let submitterCounter = SubmitterLabelCounter.load(submitterCounterId)
      if (!submitterCounter) {
        submitterCounter = new SubmitterLabelCounter(submitterCounterId)
        submitterCounter.submitter = property.submitter
        submitterCounter.label = property.label!
        submitterCounter.uniquePropertyCount = 0
      }

      submitterCounter.uniquePropertyCount = submitterCounter.uniquePropertyCount + 1
      submitterCounter.save()

      log.info("New submitter-property pair: {} for submitter: {} label: {}, count: {}", [
        submitterPairId,
        property.submitter,
        property.label!,
        submitterCounter.uniquePropertyCount.toString()
      ])
    }
  }
}

export function handleDataGroupHeartBeat(event: DataGroupHeartBeat): void {
  // Create a unique ID using transaction hash and log index
  let id = event.transaction.hash.toHexString() + "-" + event.logIndex.toString()

  let property = new Property(id)

  // Set property fields from event parameters
  // DataGroupHeartBeat has: propertyHash, dataGroupHash, dataHash (indexed), submitter (not indexed)
  property.propertyHash = event.params.propertyHash.toHexString()
  property.dataGroupHash = event.params.dataGroupHash.toHexString()
  property.submitter = event.params.submitter.toHexString()
  property.dataHash = event.params.dataHash.toHexString()

  // Set owner as the submitter (based on your requirements)
  property.owner = event.params.submitter.toHexString()

  // Try to decode dataHash and fetch from IPFS
  // Convert bytes32 dataHash back to CID using CLI logic
  let cid = bytes32ToCID(event.params.dataHash as Bytes)

  // Debug logging
  log.info("Processing DataGroupHeartBeat - dataHash: {}, converted to CID: {}", [event.params.dataHash.toHexString(), cid])

  // Fetch content from IPFS
  let ipfsResult = ipfs.cat(cid)

  if (ipfsResult) {
    log.info("✅ IPFS fetch successful for CID: {}, content length: {}", [cid, ipfsResult.length.toString()])
    property.dataContent = ipfsResult.toString()

    // Try to parse as JSON and extract label
    let jsonResult = json.try_fromBytes(ipfsResult)
    if (!jsonResult.isError) {
      let jsonObject = jsonResult.value.toObject()
      let labelValue = jsonObject.get("label")

      if (labelValue && !labelValue.isNull()) {
        property.label = labelValue.toString()
        log.info("✅ Successfully extracted label: '{}' for propertyHash: {} (HeartBeat)", [property.label!, property.propertyHash])
      } else {
        log.warning("⚠️ Label field not found in JSON for CID: {} (HeartBeat)", [cid])
        property.label = null
      }
    } else {
      log.error("❌ Failed to parse JSON from IPFS content for CID: {} (HeartBeat)", [cid])
      property.label = null
    }
  } else {
    // IPFS fetch failed - likely timeout
    log.error("❌ IPFS TIMEOUT: Failed to fetch CID: {} - Content exists but The Graph's IPFS node timed out (HeartBeat)", [cid])

    // Store the timeout info for debugging
    property.dataContent = "TIMEOUT:" + cid
    property.label = "TIMEOUT"
  }

  // Extract county based on the label type
  let county: string | null = null
  if (property.label == "Seed") {
    county = extractCountyFromSeedLabel(cid)
    if (county) {
      property.county = county
      log.info("✅ County extracted from Seed label: '{}' for dataHash: {} (HeartBeat)", [county, event.params.dataHash.toHexString()])
    }
  } else if (property.label == "County") {
    county = extractCountyFromCountyLabel(cid)
    if (county) {
      property.county = county
      log.info("✅ County extracted from County label: '{}' for dataHash: {} (HeartBeat)", [county, event.params.dataHash.toHexString()])
    }
  }

  if (!county) {
    property.county = null
    log.warning("⚠️ Failed to extract county for dataHash: {} with label: {} at block: {} (HeartBeat)", [
      event.params.dataHash.toHexString(),
      property.label ? property.label! : "null",
      event.block.number.toString()
    ])
  }

  // Set block and transaction information
  property.timestamp = event.block.timestamp
  property.blockNumber = event.block.number
  property.transactionHash = event.transaction.hash.toHexString()

  // Save the entity
  property.save()

  // Always track submitter's county counter per label (even if county extraction failed)
  let currentLabel = property.label && property.label!.length > 0 && property.label! != "TIMEOUT" ? property.label! : "Unknown"
  let submitterCounterId = property.submitter + "-" + currentLabel
  let submitterCounter = SubmitterCountyCounter.load(submitterCounterId)
  if (!submitterCounter) {
    submitterCounter = new SubmitterCountyCounter(submitterCounterId)
    submitterCounter.submitter = property.submitter
    submitterCounter.label = currentLabel
    submitterCounter.uniqueCounties = []
    submitterCounter.uniqueCountyCount = 0
    submitterCounter.totalPropertiesMined = 0
    submitterCounter.firstActivityTimestamp = event.block.timestamp
    submitterCounter.lastActivityTimestamp = event.block.timestamp
    submitterCounter.lastActivityBlockNumber = event.block.number
    submitterCounter.propertiesPerSecond = BigDecimal.fromString("0")
  }

  // Always increment totalPropertiesMined for unique properties (regardless of county success)
  let propertySubmitterLabelId = property.propertyHash + "-" + property.submitter + "-" + currentLabel
  let existingPair = PropertySubmitterPair.load(propertySubmitterLabelId)
  if (!existingPair) {
    // This is a new unique property for this submitter-label combination
    submitterCounter.totalPropertiesMined = submitterCounter.totalPropertiesMined + 1
  }

  // Only add county to list if county extraction was successful
  if (property.county && property.county!.length > 0) {
    let counties = submitterCounter.uniqueCounties
    let countyExists = false
    for (let i = 0; i < counties.length; i++) {
      if (counties[i] == property.county!) {
        countyExists = true
        break
      }
    }

    if (!countyExists) {
      counties.push(property.county!)
      submitterCounter.uniqueCounties = counties
      submitterCounter.uniqueCountyCount = counties.length
    }
  }

  // Always update timestamps and speed (regardless of county)
  submitterCounter.lastActivityTimestamp = event.block.timestamp
  submitterCounter.lastActivityBlockNumber = event.block.number

  // Calculate mining speed
  let currentTime = event.block.timestamp
  let timeElapsed = currentTime.minus(submitterCounter.firstActivityTimestamp)
  if (timeElapsed.gt(BigInt.fromI32(0))) {
    submitterCounter.propertiesPerSecond = BigInt.fromI32(submitterCounter.totalPropertiesMined).toBigDecimal().div(timeElapsed.toBigDecimal())
  }

  submitterCounter.save()

  // Track county information for mining leaderboard (only if county extracted successfully)
  if (property.county && property.county!.length > 0) {
    // Track unique (submitter, county) pairs for leaderboard
    let submitterCountyPairId = property.submitter + "-" + property.county!
    let submitterCountyPair = SubmitterCountyPair.load(submitterCountyPairId)

    if (!submitterCountyPair) {
      submitterCountyPair = new SubmitterCountyPair(submitterCountyPairId)
      submitterCountyPair.submitter = property.submitter
      submitterCountyPair.county = property.county!
      submitterCountyPair.firstSeenTimestamp = event.block.timestamp
      submitterCountyPair.firstSeenBlockNumber = event.block.number
      submitterCountyPair.save()

      log.info("New submitter-county pair from HeartBeat: {} mined county: {}", [property.submitter, property.county!])
    }

    // Track county-label combinations if label exists and is not TIMEOUT
    if (property.label && property.label!.length > 0 && property.label! != "TIMEOUT") {
      let submitterCountyLabelId = property.submitter + "-" + property.county! + "-" + property.label!
      let submitterCountyLabelPair = SubmitterCountyLabelPair.load(submitterCountyLabelId)

      if (!submitterCountyLabelPair) {
        submitterCountyLabelPair = new SubmitterCountyLabelPair(submitterCountyLabelId)
        submitterCountyLabelPair.submitter = property.submitter
        submitterCountyLabelPair.county = property.county!
        submitterCountyLabelPair.label = property.label!
        submitterCountyLabelPair.firstSeenTimestamp = event.block.timestamp
        submitterCountyLabelPair.firstSeenBlockNumber = event.block.number
        submitterCountyLabelPair.save()

        log.info("New submitter-county-label combination from HeartBeat: {} mined {} in county {}", [
          property.submitter, property.label!, property.county!
        ])
      }

      // Update counter for this specific submitter-county-label combination
      let submitterCountyLabelCounter = SubmitterCountyLabelCounter.load(submitterCountyLabelId)
      if (!submitterCountyLabelCounter) {
        submitterCountyLabelCounter = new SubmitterCountyLabelCounter(submitterCountyLabelId)
        submitterCountyLabelCounter.submitter = property.submitter
        submitterCountyLabelCounter.county = property.county!
        submitterCountyLabelCounter.label = property.label!
        submitterCountyLabelCounter.propertiesMined = 0
        submitterCountyLabelCounter.lastActivityTimestamp = event.block.timestamp
        submitterCountyLabelCounter.lastActivityBlockNumber = event.block.number
      }

      submitterCountyLabelCounter.propertiesMined = submitterCountyLabelCounter.propertiesMined + 1
      submitterCountyLabelCounter.lastActivityTimestamp = event.block.timestamp
      submitterCountyLabelCounter.lastActivityBlockNumber = event.block.number
      submitterCountyLabelCounter.save()

      log.info("Updated county-label stats from HeartBeat: {} has {} {} properties in {}", [
        property.submitter,
        submitterCountyLabelCounter.propertiesMined.toString(),
        property.label!,
        property.county!
      ])
    }

    // Update submitter's county counter per label (separate counter for each label type)
    let currentLabel = property.label && property.label!.length > 0 && property.label! != "TIMEOUT" ? property.label! : "Unknown"
    let submitterCounterId = property.submitter + "-" + currentLabel
    let submitterCounter = SubmitterCountyCounter.load(submitterCounterId)
    if (!submitterCounter) {
      submitterCounter = new SubmitterCountyCounter(submitterCounterId)
      submitterCounter.submitter = property.submitter
      submitterCounter.label = currentLabel
      submitterCounter.uniqueCounties = []
      submitterCounter.uniqueCountyCount = 0
      submitterCounter.totalPropertiesMined = 0
      submitterCounter.firstActivityTimestamp = event.block.timestamp
      submitterCounter.lastActivityTimestamp = event.block.timestamp
      submitterCounter.lastActivityBlockNumber = event.block.number
      submitterCounter.propertiesPerSecond = BigDecimal.fromString("0")
    }

    // Add county to list if not already present
    let counties = submitterCounter.uniqueCounties
    let countyExists = false
    for (let i = 0; i < counties.length; i++) {
      if (counties[i] == property.county!) {
        countyExists = true
        break
      }
    }

    if (!countyExists) {
      counties.push(property.county!)
      submitterCounter.uniqueCounties = counties
      submitterCounter.uniqueCountyCount = counties.length
    }

    // Only increment totalPropertiesMined for unique properties (deduplication)
    let propertySubmitterLabelId = property.propertyHash + "-" + property.submitter + "-" + currentLabel
    let existingPair = PropertySubmitterPair.load(propertySubmitterLabelId)
    if (!existingPair) {
      // This is a new unique property for this submitter-label combination
      submitterCounter.totalPropertiesMined = submitterCounter.totalPropertiesMined + 1
    }

    submitterCounter.lastActivityTimestamp = event.block.timestamp
    submitterCounter.lastActivityBlockNumber = event.block.number
    
    // Calculate mining speed (properties per second)
    let timeElapsed = event.block.timestamp.minus(submitterCounter.firstActivityTimestamp)
    if (timeElapsed.gt(BigInt.fromI32(0))) {
      // timeElapsed is already in seconds, so we can directly calculate
      submitterCounter.propertiesPerSecond = BigInt.fromI32(submitterCounter.totalPropertiesMined).toBigDecimal().div(timeElapsed.toBigDecimal())
    }
    
    submitterCounter.save()
    
    log.info("Updated county stats: {} has {} unique counties, {} total properties, speed: {} props/sec", [
      property.submitter,
      submitterCounter.uniqueCountyCount.toString(),
      submitterCounter.totalPropertiesMined.toString(),
      submitterCounter.propertiesPerSecond.toString()
    ])
    
    // Update county-specific counter
    let countyCounter = CountyCounter.load(property.county!)
    if (!countyCounter) {
      countyCounter = new CountyCounter(property.county!)
      countyCounter.county = property.county!
      countyCounter.uniquePropertiesCount = 0
    }
    
    countyCounter.uniquePropertiesCount = countyCounter.uniquePropertiesCount + 1
    countyCounter.save()
    
    log.info("Mining stats updated from HeartBeat - submitter: {} county: {}", [
      property.submitter,
      property.county!
    ])
  }
  
  // Track unique (propertyHash, label) pairs if label exists and not TIMEOUT
  if (property.label && property.label!.length > 0 && property.label! != "TIMEOUT") {
    // Track unique (propertyHash, label) pairs if label exists
    let pairId = property.propertyHash + "-" + property.label!
    let pair = PropertyLabelPair.load(pairId)
    
    // Only create if this pair doesn't exist yet (deduplication)
    if (!pair) {
      pair = new PropertyLabelPair(pairId)
      pair.propertyHash = property.propertyHash
      pair.label = property.label!
      pair.firstSeenTimestamp = event.block.timestamp
      pair.firstSeenBlockNumber = event.block.number
      pair.save()
      
      // Update counter for this label
      let counter = LabelCounter.load(property.label!)
      if (!counter) {
        counter = new LabelCounter(property.label!)
        counter.label = property.label!
        counter.uniquePropertyCount = 0
      }
      
      counter.uniquePropertyCount = counter.uniquePropertyCount + 1
      counter.save()
      
      log.info("New unique pair created from HeartBeat: {} for label: {}, total count: {}", [
        pairId, 
        property.label!, 
        counter.uniquePropertyCount.toString()
      ])
    }
    
    // Track unique (propertyHash, submitter, label) combinations
    let submitterPairId = property.propertyHash + "-" + property.submitter + "-" + property.label!
    let submitterPair = PropertySubmitterPair.load(submitterPairId)
    
    // Only create if this submitter-property-label combination doesn't exist yet
    if (!submitterPair) {
      submitterPair = new PropertySubmitterPair(submitterPairId)
      submitterPair.propertyHash = property.propertyHash
      submitterPair.submitter = property.submitter
      submitterPair.label = property.label!
      submitterPair.firstSeenTimestamp = event.block.timestamp
      submitterPair.firstSeenBlockNumber = event.block.number
      submitterPair.save()
      
      // Update counter for this submitter-label combination
      let submitterCounterId = property.submitter + "-" + property.label!
      let submitterCounter = SubmitterLabelCounter.load(submitterCounterId)
      if (!submitterCounter) {
        submitterCounter = new SubmitterLabelCounter(submitterCounterId)
        submitterCounter.submitter = property.submitter
        submitterCounter.label = property.label!
        submitterCounter.uniquePropertyCount = 0
      }
      
      submitterCounter.uniquePropertyCount = submitterCounter.uniquePropertyCount + 1
      submitterCounter.save()
      
      log.info("New submitter-property pair from HeartBeat: {} for submitter: {} label: {}, count: {}", [
        submitterPairId,
        property.submitter,
        property.label!,
        submitterCounter.uniquePropertyCount.toString()
      ])
    }
  }
}