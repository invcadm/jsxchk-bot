# PayPal Response Codes Reference

Reference for the codes returned by PayPal Orders v2 / Payments v2 card flows, based on PayPal's official documentation and `@paypal/paypal-server-sdk` enums.

Sources:
- PayPal Orders v2 error messages / Payments v2 error messages
- PayPal `ProcessorResponseCode` enum (Orders v2 / Payments v2)
- PayPal Card decline errors (`processor_response.avs_code`, `cvv_code`, `response_code`)
- PayPal Capture status / status details definitions
- PayPal Handling payment failures guide

---

## 1. Processor Response Codes (`processor_response.response_code`)

Returned for non-PayPal card processor outcomes. Format in gate output is `Reason (code)`, e.g. `Insufficient funds (5120)`.

### Approved / retryable / reference

| Code | Meaning | Description |
| --- | --- | --- |
| `0000` | Approved | Transaction approved. |
| `00N7` | CVV2 failure - possible retry with CVV | CVV2 failed, retry with correct CVV may succeed. |
| `0100` | Referral | Issuer requested referral / manual review. |
| `0390` | Account not found | Account could not be found. |
| `0500` | Do not honor | Issuer declined without a specific reason. |
| `0580` | Unauthorized transaction | Transaction not authorized. |
| `0800` | Bad response - reversal required | Bad response; reversal required. |
| `0880` | Cryptographic failure | Cryptographic processing failure. |
| `0890` | Unacceptable PIN | PIN rejected. |
| `0960` | System malfunction | System malfunction. |
| `0R00` | Cancelled payment | Payment cancelled. |
| `1000` | Partial authorization | Only part of the amount was authorized. |
| `10BR` | Issuer rejected | Issuer rejected the transaction. |
| `7600` | Approved - non-capture | Approved but not captured. |
| `9100` | Declined - please retry | Declined, retry allowed. |
| `5920` | Issuer not available - retriable | Issuer temporarily unavailable; retry allowed. |
| `8110` | Retriable communication error | Temporary communication error; retry allowed. |

### Invalid data / invalid account / invalid merchant

| Code | Meaning | Description |
| --- | --- | --- |
| `1300` | Invalid data format | Data format is invalid. |
| `1310` | Invalid amount | Amount is invalid. |
| `1312` | Invalid transaction card issuer or acquirer | Invalid card issuer or acquirer. |
| `1317` | Invalid capture date | Capture date is invalid. |
| `1320` | Invalid currency code | Currency code is invalid. |
| `1330` | Invalid account | Account is invalid. |
| `1335` | Invalid account - recurring | Invalid account for recurring transaction. |
| `1340` | Invalid terminal | Terminal is invalid. |
| `1350` | Invalid merchant | Merchant is invalid. |
| `1352` | Restricted or inactive account | Account is restricted or inactive. |
| `1360` | Bad processing code | Processing code is invalid. |
| `1370` | Invalid MCC | Merchant category code is invalid. |
| `1380` | Invalid expiration | Expiration date is invalid. |
| `1382` | Invalid card verification value | Card verification value is invalid. |
| `1384` | Invalid life cycle of transaction | Transaction life cycle is invalid. |
| `1390` | Invalid order | Order is invalid. |
| `1393` | Transaction cannot be completed | Transaction cannot be completed. |

### Card / issuer declines

| Code | Meaning | Description |
| --- | --- | --- |
| `5100` | Generic decline | Generic processor decline. |
| `5110` | CVV verification failed | CVV2 verification failed. |
| `5120` | Insufficient funds or available credit | Card or account has insufficient funds or available credit. |
| `5130` | Invalid PIN | PIN is invalid. |
| `5135` | Declined - PIN tries exceeded | PIN attempt limit exceeded. |
| `5140` | Card closed | Card account is closed. |
| `5150` | Pickup card - special conditions | Pickup card; do not retry same card. |
| `5160` | Unauthorized user | User is not authorized. |
| `5170` | AVS verification failed | Address verification failed. |
| `5180` | Invalid or restricted card | Card is invalid or restricted. |
| `5190` | Soft AVS | Soft AVS failure. |
| `5200` | Duplicate transaction | Duplicate transaction detected. |
| `5210` | Invalid transaction | Transaction is invalid. |
| `5400` | Expired card | Card is expired. |
| `5500` | Incorrect PIN - re-enter | Incorrect PIN; re-entry allowed. |
| `5650` | Strong customer authentication required | SCA / 3DS authentication required. |
| `5700` | Transaction not permitted | Transaction outside permitted business scope. |
| `5710` | Transaction attempts exceed limit | Attempt limit exceeded. |
| `5800` | Reversal rejected | Reversal was rejected. |
| `5900` | Invalid issue | Invalid issue number/date. |
| `5910` | Issuer not available - not retriable | Issuer unavailable; do not retry. |
| `5930` | Card not activated | Card has not been activated. |
| `5950` | Declined due to updated account | Card replaced by an updated account/card. |
| `6300` | Account not on file | Account is not on file. |
| `7700` | 3DS error | 3-D Secure error. |
| `7710` | Authentication failed | Authentication failed. |
| `7800` | BIN error | Bank identification number error. |
| `7900` | PIN error | PIN error. |
| `9500` | Suspected fraud / risk decline | Suspected fraud or risk decline. |
| `9510` | Security violation | Security violation. |
| `9520` | Lost or stolen card | Card reported lost or stolen. |
| `9530` | Hold - call center | Hold; merchant must call card center. |
| `9540` | Refused card | Card refused. |
| `9600` | Unrecognized response code | Processor returned an unknown code. |

### Processor / communication / system errors

| Code | Meaning | Description |
| --- | --- | --- |
| `8000` | Processor system error | Processor system error. |
| `8010` | Host key error | Host key error. |
| `8020` | Configuration error | Configuration error. |
| `8030` | Unsupported operation | Operation not supported. |
| `8100` | Fatal communication error | Fatal communication error. |
| `8220` | System unavailable | Processor/system unavailable. |

### PayPal / Braintree extended processor codes

| Code | Meaning | Description |
| --- | --- | --- |
| `PCNR` | Contingencies not resolved | Contingencies were not resolved. |
| `PCVV` | CVV failure | CVV failure. |
| `PP06` | Account closed | Account was previously open and is now closed. |
| `PPRN` | Reattempt not permitted | Reattempt is not permitted. |
| `PPAD` | Billing address | Billing address issue. |
| `PPAB` | Account blocked by issuer | Issuer blocked the account. |
| `PPAE` | Amex disabled | American Express is disabled. |
| `PPAG` | Adult gaming unsupported | Adult gaming is unsupported. |
| `PPAI` | Amount incompatible | Amount is incompatible. |
| `PPAR` | Auth result | Authorization result. |
| `PPAU` | MCC code | MCC code issue. |
| `PPAV` | ARC AVS | ARC AVS result. |
| `PPAX` | Amount exceeded | Amount exceeded limit. |
| `PPBG` | Bad gaming | Gaming transaction rejected. |
| `PPC2` | ARC CVV | ARC CVV result. |
| `PPCE` | CE registration incomplete | CE registration incomplete. |
| `PPCO` | Country | Country restriction. |
| `PPCR` | Credit error | Credit processing error. |
| `PPCT` | Card type unsupported | Card type is unsupported. |
| `PPCU` | Currency used invalid | Currency used is invalid. |
| `PPD3` | Secure error 3DS | 3-D Secure error. |
| `PPDC` | DCC unsupported | Dynamic currency conversion unsupported. |
| `PPDI` | Diners reject | Diners card rejected. |
| `PPDV` | Auth message | Authorization message. |
| `PPDT` | Decline threshold breach | Decline threshold breached. |
| `PPEF` | Expired funding instrument | Funding instrument is expired. |
| `PPEL` | Exceeds frequency limit | Frequency limit exceeded. |
| `PPER` | Internal system error | Internal system error. |
| `PPEX` | Expiry date | Expiry date issue. |
| `PPFE` | Funding source already exists | Funding source already exists. |
| `PPFI` | Invalid funding instrument | Funding instrument is invalid. |
| `PPFR` | Restricted funding instrument | Funding instrument is restricted. |
| `PPFV` | Field validation failed | Field validation failed. |
| `PPGR` | Gaming refund error | Gaming refund error. |
| `PPH1` | H1 error | H1 error. |
| `PPIF` | Idempotency failure | Idempotency failure. |
| `PPII` | Invalid input failure | Invalid input. |
| `PPIM` | ID mismatch | ID mismatch. |
| `PPIT` | Invalid trace ID | Trace ID is invalid. |
| `PPLR` | Late reversal | Reversal was late. |
| `PPLS` | Large status code | Large status code. |
| `PPMB` | Missing business rule or data | Missing business rule or data. |
| `PPMC` | Blocked Mastercard | Mastercard is blocked. |
| `PPMD` | Deprecated PPMD | Deprecated code. |
| `PPNC` | Not supported NRC | NRC not supported. |
| `PPNL` | Exceeds network frequency limit | Network frequency limit exceeded. |
| `PPNM` | No MID found | Merchant ID not found. |
| `PPNT` | Network error | Network error. |
| `PPPH` | No phone for DCC transaction | No phone number for DCC transaction. |
| `PPPI` | Invalid product | Product is invalid. |
| `PPPM` | Invalid payment method | Payment method is invalid. |
| `PPQC` | Quasi-cash unsupported | Quasi-cash is unsupported. |
| `PPRE` | Unsupported refund on pending BC | Refund unsupported on pending bank/BC transaction. |
| `PPRF` | Invalid parent transaction status | Parent transaction status invalid. |
| `PPRR` | Merchant not registered | Merchant is not registered. |
| `PPS0` | Bank auth row mismatch | Bank authorization row mismatch. |
| `PPS1` | Bank auth row settled | Bank authorization row settled. |
| `PPS2` | Bank auth row voided | Bank authorization row voided. |
| `PPS3` | Bank auth expired | Bank authorization expired. |
| `PPS4` | Currency mismatch | Currency mismatch. |
| `PPS5` | Credit card mismatch | Credit card mismatch. |
| `PPS6` | Amount mismatch | Amount mismatch. |
| `PPSC` | ARC score | ARC score. |
| `PPSD` | Status description | Status description. |
| `PPSE` | Amex denied | American Express denied. |
| `PPTE` | Verification token expired | Verification token expired. |
| `PPTF` | Invalid trace reference | Trace reference invalid. |
| `PPTI` | Invalid transaction ID | Transaction ID invalid. |
| `PPTR` | Verification token revoked | Verification token revoked. |
| `PPTT` | Transaction type unsupported | Transaction type unsupported. |
| `PPTV` | Invalid verification token | Verification token invalid. |
| `PPUA` | User not authorized | User not authorized. |
| `PPUC` | Currency code unsupported | Currency code unsupported. |
| `PPUE` | Unsupported entity | Entity unsupported. |
| `PPUI` | Unsupported installment | Installment unsupported. |
| `PPUP` | Unsupported POS flag | POS flag unsupported. |
| `PPUR` | Unsupported reversal | Reversal unsupported. |
| `PPVC` | Validate currency | Currency validation required. |
| `PPVE` | Validation error | Validation error. |
| `PPVT` | Virtual terminal unsupported | Virtual terminal unsupported. |

---

## 2. AVS Codes (`processor_response.avs_code`)

Address Verification System result codes.

### Visa, Mastercard, Discover, American Express

| Code | Meaning | Matched details |
| --- | --- | --- |
| `A` | Address | Address only (no ZIP code). |
| `B` | International "A" | Address only (no ZIP code). |
| `C` | International "N" | Nothing matches; transaction declined. |
| `D` | International "X" | Address and postal code. |
| `E` | Not allowed for MOTO / Internet / phone | Not applicable; transaction declined. |
| `F` | UK-specific "X" | Address and postal code. |
| `G` | Global unavailable | Not applicable. |
| `I` | International unavailable | Not applicable. |
| `M` | Address | Address and postal code. |
| `N` | No | Nothing matches; transaction declined. |
| `P` | Postal (International "Z") | Postal code only (no address). |
| `R` | Retry | Retry the request. |
| `S` | Service not supported | Not applicable. |
| `U` | Unavailable | Service unavailable / information not available. |
| `W` | Whole ZIP | Nine-digit ZIP code only (no address). |
| `X` | Exact match | Address and nine-digit ZIP code. |
| `Y` | Yes | Address and five-digit ZIP code. |
| `Z` | ZIP | Five-digit ZIP code only (no address). |
| All others | Error | Not applicable. |

### Maestro

| Code | Meaning | Matched details |
| --- | --- | --- |
| `0` | All address information matched | All information matched. |
| `1` | None matched | None; transaction declined. |
| `2` | Part of address matched | Partial. |
| `3` | Merchant did not provide AVS information | Not processed. |
| `4` / `U` | Address not checked or acquirer had no response | Service unavailable. |
| `Null` | No AVS response obtained | Default value. |

---

## 3. CVV Codes (`processor_response.cvv_code`)

Card Verification Value result codes.

### Visa, Mastercard, Discover, American Express

| Code | Meaning | Matched details |
| --- | --- | --- |
| `E` | Error - unrecognized or unknown response | Not applicable. |
| `I` | Invalid or null | Not applicable. |
| `M` | Match | CVV2 / CSC matched. |
| `N` | No match | CVV2 / CSC did not match. |
| `P` | Not processed | Not applicable. |
| `S` | Service not supported | Not applicable. |
| `U` | Unknown - issuer not certified | Not applicable. |
| `X` | No response | Not applicable. |
| All others | Error | Not applicable. |

### Maestro

| Code | Meaning | Matched details |
| --- | --- | --- |
| `0` | Matched | CVV2 matched. |
| `1` | No match | CVV2 did not match. |
| `2` | Merchant has not implemented CVV2 handling | Not applicable. |
| `3` | Merchant indicated CVV2 is not present on card | Not applicable. |
| `4` / `X` | Service not available | Not applicable. |
| All others | Error | Not applicable. |

---

## 4. Payment Advice Codes (`processor_response.payment_advice_code`)

Returned with some declined card transactions by Visa / Mastercard networks.

| Code | Meaning |
| --- | --- |
| `01` | Mastercard: expired card account upgrade or portfolio sale conversion; obtain new account info. |
| `02` | Mastercard: over credit limit or insufficient funds; retry after 72 hours. Visa: cardholder wants to stop one specific recurring payment; do not resubmit same transaction. |
| `03` | Mastercard: account closed as fraudulent; obtain another payment type. Visa: cardholder wants to stop all recurring payments for this merchant. |
| `04` | Mastercard: token requirements not fulfilled for this token type. |
| `21` | Mastercard: cardholder failed to cancel recurring payment through merchant; stop recurring requests. Visa: all recurring payments canceled for card number. |
| `22` | Mastercard: merchant does not qualify for product code. |
| `24` | Mastercard: retry after 1 hour. |
| `25` | Mastercard: retry after 24 hours. |
| `26` | Mastercard: retry after 2 days. |
| `27` | Mastercard: retry after 4 days. |
| `28` | Mastercard: retry after 6 days. |
| `29` | Mastercard: retry after 8 days. |
| `30` | Mastercard: retry after 10 days. |
| `40` | Mastercard: consumer non-reloadable prepaid card. |
| `43` | Mastercard: consumer multi-use virtual card number. |

---

## 5. Capture Status (`capture.status`)

| Status | Meaning |
| --- | --- |
| `COMPLETED` | Funds for the captured payment were credited to the payee's PayPal account. |
| `DECLINED` | Funds could not be captured. |
| `PARTIALLY_REFUNDED` | Less than the captured amount was refunded to the payer. |
| `PENDING` | Funds not yet credited to the payee; see `status_details.reason`. |
| `REFUNDED` | Captured amount was fully refunded to the payer. |
| `FAILED` | An error occurred while capturing payment. |

### Capture / Authorization incomplete reasons (`status_details.reason`)

| Reason | Meaning |
| --- | --- |
| `BUYER_COMPLAINT` | Payer initiated a dispute for this captured payment. |
| `CHARGEBACK` | Captured funds reversed after payer disputed with card issuer. |
| `ECHECK` | Payer paid by eCheck that has not cleared. |
| `INTERNATIONAL_WITHDRAWAL` | Withdrawal requires account review/acceptance. |
| `OTHER` | No specific reason provided; check PayPal account. |
| `PENDING_REVIEW` | Capture is pending manual review. |
| `RECEIVING_PREFERENCE_MANDATES_MANUAL_ACTION` | Payee receiving preferences require manual action. |
| `REFUNDED` | Captured funds were refunded. |
| `TRANSACTION_APPROVED_AWAITING_FUNDING` | Payer must send funds (manual EFT). |
| `UNILATERAL` | Payee does not have a PayPal account. |
| `VERIFICATION_REQUIRED` | Payee's PayPal account is not verified. |
| `DECLINED_BY_RISK_FRAUD_FILTERS` | Payee risk/fraud filter failed the transaction (capture or authorization). |

---

## 6. Order & Authorization Statuses

### Order status

| Status | Meaning |
| --- | --- |
| `CREATED` | Order created with specified context. |
| `SAVED` | Order saved and persisted; capture still pending. |
| `APPROVED` | Customer approved payment via PayPal wallet or card/bank source. |
| `VOIDED` | All purchase units in the order are voided. |
| `COMPLETED` | Payment intent completed and `payments` resource created; inspect capture status for final outcome. |
| `PAYER_ACTION_REQUIRED` | Buyer must complete an action (e.g. 3DS authentication). |

### Authorization status

| Status | Meaning |
| --- | --- |
| `CREATED` | Authorization created; no captures yet. |
| `CAPTURED` | One or more captures made against the authorization. |
| `DENIED` | PayPal cannot authorize funds for this payment. |
| `PARTIALLY_CAPTURED` | Captured amount is less than original authorization. |
| `VOIDED` | Authorization voided; no further captures allowed. |
| `PENDING` | Authorization pending; see status details. |

---

## 7. Common PayPal API Error / Issue Codes

PayPal `422 UNPROCESSABLE_ENTITY` responses return a `details[]` array with an `issue` code. `pp_gate.py` maps known issues to readable names.

### Payment / funding / risk

| Issue | Meaning | Typical handling |
| --- | --- | --- |
| `INSTRUMENT_DECLINED` | Instrument declined by processor/bank or cannot be used for this payment. | Decline. |
| `PAYMENT_SOURCE_DECLINED` | Payment source declined. | Decline. |
| `CARD_EXPIRED` | Card is expired. | Decline. |
| `REFERENCED_CARD_EXPIRED` | Saved/referenced card is expired. | Decline. |
| `PAYER_CANNOT_PAY` | Payer cannot pay using selected method; may be insufficient funds, account restriction, unverified account, risk, or processor decline. | Retryable in this gate with fresh proxy/session/order. |
| `TRANSACTION_REFUSED` | Transaction refused by risk/processor. | Decline. |
| `PAYMENT_DENIED` | Payment denied by PayPal. | Decline. |
| `INVALID_ACCOUNT_STATUS` | Payer account is locked, inactive, or invalid. | Decline. |
| `REJECTED_DUE_TO_RISK_REVERSAL` | Rejected due to chargeback/dispute/risk reversal. | Decline. |
| `REDIRECT_PAYER_FOR_ALTERNATE_FUNDING` | Selected funding source failed; payer must pick another. | Decline / alternate method. |
| `MAX_NUMBER_OF_PAYMENT_ATTEMPTS_EXCEEDED` | Too many failed attempts. | Decline. |
| `PAYER_ACTION_REQUIRED` | Payer must complete 3DS or another action. | Needs buyer action. |
| `COMPLIANCE_VIOLATION` | PayPal compliance block. | Decline. |
| `PAYEE_ACCOUNT_INVALID` | Payee account invalid. | Error. |
| `PAYEE_ACCOUNT_RESTRICTED` | Payee account restricted. | Error. |
| `PAYER_ACCOUNT_RESTRICTED` | Payer account restricted. | Decline. |
| `PAYEE_NOT_ENABLED_FOR_CARD_PROCESSING` / `NOT_ENABLED_FOR_CARD_PROCESSING` | Payee not enabled to receive card payments. | Error. |
| `NOT_ENABLED_FOR_PAYMENT_SOURCE` | Payment source not enabled for merchant/app. | Error. |
| `CARD_COUNTRY_NOT_SUPPORTED` | Card issuing country not supported. | Decline. |
| `CURRENCY_NOT_SUPPORTED` / `CURRENCY_NOT_SUPPORTED_FOR_COUNTRY` / `CURRENCY_NOT_SUPPORTED_FOR_CARD_TYPE` | Currency not supported. | Error. |
| `PAYEE_COUNTRY_NOT_SUPPORTED_FOR_PAYMENT_SOURCE` | Payee country not supported for payment source. | Error. |
| `ACTION_DOES_NOT_MATCH_INTENT` | Action does not match order intent. | Error. |
| `UNPROCESSABLE_ENTITY` | Processor rejected request. | Error/decline. |
| `INSUFFICIENT_FUNDS` | Insufficient funds. | Decline. |
| `CVV_FAILURE` / `INVALID_SECURITY_CODE` | CVV verification failed. | Decline. |
| `AVS_FAILURE` | Address verification failed. | Decline. |
| `BILLING_ADDRESS_INVALID` | Billing address invalid. | Decline. |

### Order / request validation

| Issue | Meaning |
| --- | --- |
| `ORDER_NOT_APPROVED` | Buyer has not approved the order yet. |
| `ORDER_ALREADY_CAPTURED` | Order already captured; only one capture per order. |
| `ORDER_ALREADY_AUTHORIZED` | Order already authorized. |
| `ORDER_ALREADY_COMPLETED` | Order already completed and cannot be modified. |
| `AMOUNT_MISMATCH` | Purchase unit amount breakdown does not match. |
| `ITEM_TOTAL_MISMATCH` | Item total does not match order amount. |
| `VALIDATION_ERROR` | Invalid or missing request data. |
| `UNPROCESSABLE_ENTITY` | Business validation failed; inspect `details[].issue`. |
| `INVALID_REQUEST` | Request malformed or violates schema. |
| `INVALID_PARAMETER_VALUE` | Parameter value invalid. |
| `AUTHENTICATION_FAILURE` | Missing/invalid credentials or Authorization header. |
| `PERMISSION_DENIED` | Caller lacks scope/permission. |
| `RESOURCE_NOT_FOUND` | Resource ID not found or wrong environment/account. |
| `DUPLICATE_INVOICE_ID` | Invoice ID already used. |
| `SHIPPING_ADDRESS_INVALID` | Shipping address invalid. |
| `CANNOT_BILL_PAST_DUE_BALANCE` | Subscription suspended due to past-due balance. |
| `INTERNAL_SERVER_ERROR` | PayPal internal server error; retry with backoff. |
| `SERVICE_UNAVAILABLE` | PayPal service unavailable; retry with backoff. |
| `RATE_LIMIT_REACHED` | Too many requests; honor `Retry-After`. |

### HTTP status quick reference

| HTTP | Name | Meaning |
| --- | --- | --- |
| `200` | OK | Request succeeded. |
| `201` | Created | Resource created. |
| `202` | Accepted | Request accepted for later processing. |
| `204` | No Content | Success with no body. |
| `400` | `INVALID_REQUEST` | Malformed request / schema violation. |
| `401` | `AUTHENTICATION_FAILURE` | Missing or invalid authentication. |
| `403` | `NOT_AUTHORIZED` | Valid credentials but insufficient permission. |
| `404` | `RESOURCE_NOT_FOUND` | Resource does not exist. |
| `409` | `RESOURCE_CONFLICT` | Request conflicts with another in-progress request. |
| `422` | `UNPROCESSABLE_ENTITY` | Business validation / payment decline / risk. |
| `429` | `RATE_LIMIT_REACHED` | Rate limit exceeded. |
| `500` | `INTERNAL_SERVER_ERROR` | PayPal system error. |
| `503` | `SERVICE_UNAVAILABLE` | Temporary service outage/maintenance. |

---

## 8. Current Gate Mapping (`pp_gate.py`)

| PayPal outcome | Gate status | Hit? | Retried? |
| --- | --- | --- | --- |
| Capture status `COMPLETED` | `CHARGED` | Yes | No |
| Status `APPROVED` or processor code `0000`, `5120`, `5650` | `APPROVED` | Yes | No |
| Status `DECLINED` / `FAILED` / `DENIED` | `DECLINED` | No | No |
| Issue `INSTRUMENT_DECLINED`, `CARD_EXPIRED`, etc. | `DECLINED` | No | No |
| Issue `PAYER_CANNOT_PAY` | `ERROR` until retries exhausted | No | Yes, up to 3 retries with fresh proxy/session/order |
| Transient HTTP/network/JSON/order errors | `ERROR` until retries exhausted | No | Yes, up to 3 retries with fresh proxy/session/order |
| Final retry with no processor response | `ERROR` (`No processor response`) | No | Stops |

Proxy rule: every request in the GiveWP + PayPal flow goes through the selected proxy. Each card and each retry advances to the next saved proxy via `_PPProxyRotator`.
