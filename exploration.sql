
-- 1. Data quality checks for raw_customers

-- หา customer_id ซ้ำในระบบลูกค้า
SELECT customer_id, COUNT(*) as duplicate_count
FROM raw_customers
GROUP BY customer_id
HAVING COUNT(*) > 1;

-- หา Email ซ้ำในระบบลูกค้า
SELECT 
    email, 
    COUNT(*) as duplicate_count 
FROM raw_customers 
WHERE email IS NOT NULL 
GROUP BY email 
HAVING COUNT(*) > 1
ORDER BY duplicate_count DESC;

-- เช็คค่า NULL /รูปแบบ Email ผิดปกติ
SELECT 
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) as missing_customer_id,
    SUM(CASE WHEN email IS NULL OR email = '' THEN 1 ELSE 0 END) as missing_email,
    SUM(CASE WHEN full_name IS NULL OR full_name = '' THEN 1 ELSE 0 END) as missing_full_name,
    SUM(CASE WHEN email NOT LIKE '%@%' AND email IS NOT NULL THEN 1 ELSE 0 END) as invalid_email_format,
    SUM(CASE WHEN phone IS NULL OR phone = '' THEN 1 ELSE 0 END) as missing_phone,
    SUM(CASE WHEN raw_customers.signup_date IS NULL THEN 1 ELSE 0 END) as missing_signup_date
FROM raw_customers;

-- เช็คว่าวันสมัคร (signup_date) อยู่ในอนาคตหรือไม่
SELECT customer_id, signup_date 
FROM raw_customers 
WHERE date(signup_date) > CURRENT_DATE;

-- เบอร์โทรที่มีตัวอักษรปนอยู่ (เช่น vanity number, extension)
SELECT customer_id, phone
FROM raw_customers
WHERE phone IS NOT NULL
  AND phone GLOB '*[A-Za-z]*';



-- 2. Data quality checks for raw_orders


-- หา order_id ซ้ำในระบบ Order
SELECT order_id, COUNT(*) as duplicate_count
FROM raw_orders
GROUP BY order_id
HAVING COUNT(*) > 1;

-- ค้นหา Order ที่ยอดเงินติดลบหรือเป็น 0
SELECT 
    order_id, 
    customer_id, 
    total_amount 
FROM raw_orders 
WHERE total_amount <= 0;
-- เช็คค่า NULL
SELECT 
    SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) as missing_order_id,
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) as missing_customer_id,
    SUM(CASE WHEN order_date IS NULL THEN 1 ELSE 0 END) as missing_order_date,
    SUM(CASE WHEN total_amount IS NULL THEN 1 ELSE 0 END) as missing_total_amount,
    SUM(CASE WHEN currency IS NULL THEN 1 ELSE 0 END) as missing_currency,
    SUM(CASE WHEN raw_orders.status IS NULL THEN 1 ELSE 0 END) as missing_status
FROM raw_orders;

-- ดูสถานะ order ทั้งหมด 
SELECT 
    status, 
    COUNT(*) as order_count,
    SUM(total_amount) as total_revenue
FROM raw_orders 
GROUP BY status;

-- ดูสกุลเงินที่มีในระบบ Order
SELECT 
    currency, 
    COUNT(*) as order_count 
FROM raw_orders 
GROUP BY currency;

-- เช็คว่าวันสั่งซื้อ (order_date) อยู่ในอนาคตมั้ย
SELECT order_id, order_date 
FROM raw_orders 
WHERE date(order_date) > CURRENT_DATE;


-- 3. Cross-Table & Business Logic Checks


-- หา Order ที่ระบุ customer_id ที่ไม่มีตัวตนในตารางลูกค้า
SELECT 
    o.order_id, 
    o.customer_id,
    o.total_amount
FROM raw_orders o
LEFT JOIN raw_customers c ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;

-- หา Order ที่เกิดก่อนวันที่ลูกค้าสมัครสมาชิก (signup_date)
SELECT 
    o.order_id,
    o.customer_id,
    c.signup_date,
    o.order_date
FROM raw_orders o
JOIN raw_customers c ON o.customer_id = c.customer_id
WHERE date(o.order_date) < date(c.signup_date);

-- 
SELECT * FROM raw_customers WHERE customer_id IN (1, 2);