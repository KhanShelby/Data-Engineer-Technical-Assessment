## สรุปผล Part 1: Data Exploration & Understanding (SQL)

### raw_customers
- **customer_id ซ้ำ 2 กลุ่ม** (customer_id `1` และ `2` มีคนละ 2 แถว)
- **Email หายไป 2 ราย**, **เบอร์โทรหายไป 2 ราย** (customer_id, full_name, invalid_email_format, signup_date ไม่มีปัญหา = 0 ทั้งหมด)
- signup_date ไม่มีค่าในอนาคต (**0 รายการ**)
- **เบอร์โทรมีตัวอักษรปน 2 ราย**: customer `4` (`Ext 444`), customer `9` (`1-800-555-DINO`)

### raw_orders
- order_id ไม่มีค่าซ้ำ (**0 รายการ**)
- **ยอดเงินติดลบ/ศูนย์ 3 รายการ**: order `103` (-50), `113` (-100), `114` (0)
- **order_date หายไป 1 รายการ** (order `117`), **currency หายไป 2 รายการ** (order_id, customer_id, total_amount, status ไม่มีปัญหา = 0)
- **Status breakdown**: `COMPLETED` 16 รายการ (38,619.99), `SYSTEM_ERROR` 2 รายการ (-150.0), `CANCELLED` 1 รายการ (15.99), `PENDING` 1 รายการ (55.0)
- **Currency**: `USD` 9, `EUR` 5, `JPY` 2, `GBP` 2, ว่าง 2 รายการ
- order_date ไม่มีค่าในอนาคต (**0 รายการ**)

### Cross-table
- **Orphaned orders 2 รายการ** (`106`, `118`) อ้างอิง customer_id `99` ที่ไม่มีอยู่จริง
- **Time paradox 11 รายการ** (order_date เกิดก่อน signup_date)