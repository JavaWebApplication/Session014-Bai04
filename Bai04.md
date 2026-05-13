Phần 1: Phân tích & Đề xuất giải pháp
1. Phân tích I/O (Input/Output)
Dữ liệu đầu vào (Input): productId, quantity, userId, timestamp (thời điểm bắt đầu giữ hàng).

Kết quả mong đợi (Output):

Giữ chỗ thành công: Sản phẩm bị "khóa" tạm thời, giảm số lượng khả dụng cho người khác.

Thanh toán xong: Trừ kho vĩnh viễn.

Hết hạn/Hủy: Số lượng được hoàn trả vào kho một cách an toàn.

2. Đề xuất các giải pháp
Giải pháp 1: Trạng thái đơn hàng (Pending) kết hợp Scheduled Task (Khuyên dùng)

Ý tưởng: Khi khách nhấn Checkout, hệ thống tạo một đơn hàng ở trạng thái PENDING_PAYMENT và trừ kho ngay lập tức. Một tiến trình chạy ngầm (Background Job) sẽ quét các đơn hàng này sau mỗi 1 phút. Nếu đơn nào quá 15 phút chưa thanh toán, hệ thống sẽ hủy đơn và cộng lại kho.

Giải pháp 2: Sử dụng Isolation Level - Repeatable Read

Ý tưởng: Tận dụng tính chất của Database để giữ các dòng dữ liệu. Tuy nhiên, việc giữ kết nối mở (Transaction) trong 15 phút là điều tối kỵ vì nó sẽ chiếm dụng toàn bộ Connection Pool, khiến website sập ngay lập tức.

Phần 2: So sánh và Lựa chọn
Tiêu chí,Giải pháp 1: Pending Status + Scheduled Task,Giải pháp 2: Long-running Transaction
Tốc độ xử lý,"Rất nhanh, không giữ khóa lâu.",Rất chậm do chờ đợi khóa dữ liệu.
Độ an toàn dữ liệu,"Rất cao, có lịch sử (Log) đơn hàng rõ ràng.","Dễ gây Deadlock, mất dữ liệu khi crash server."
Tài nguyên bộ nhớ,Tốn một ít cho tiến trình quét ngầm.,Cực kỳ tốn (chiếm dụng Connection Pool).
Độ phức tạp,Trung bình (cần viết thêm Logic quét).,"Thấp lúc đầu, nhưng cực khó bảo trì về sau."

Phần 3: Thiết kế và Triển khai
1. Thiết kế các bước (Flowchart)
Khách nhấn Checkout: Bắt đầu Transaction ngắn -> Kiểm tra kho -> Tạo Đơn PENDING -> Trừ Kho -> Commit.

Khách thanh toán: Bắt đầu Transaction ngắn -> Đổi trạng thái PAID -> Commit.

Hệ thống quét (15 phút/lần): Tìm Đơn PENDING > 15 phút -> Bắt đầu Transaction -> Cộng lại kho -> Đổi trạng thái EXPIRED -> Commit.

2. Triển khai code (Hibernate + Spring Task)
A. Logic giữ chỗ (Reserve Stock)
public void reserveProduct(Long productId, int qty) throws Exception {
    Session session = sessionFactory.openSession();
    Transaction tx = session.beginTransaction();
    try {
        // Khóa dòng để tránh tranh chấp đồng thời (Pessimistic Lock)
        Product p = session.get(Product.class, productId, LockMode.PESSIMISTIC_WRITE);
        if (p == null) throw new Exception("Sản phẩm đã bị xóa khỏi danh mục!");
        if (p.getStock() < qty) throw new Exception("Không đủ hàng trong kho!");

        p.setStock(p.getStock() - qty); // Tạm giữ hàng
        session.update(p);
        
        // Tạo đơn hàng tạm
        Order order = new Order(productId, qty, "PENDING", LocalDateTime.now());
        session.save(order);
        
        tx.commit();
    } catch (Exception e) {
        if (tx != null) tx.rollback();
        throw e;
    } finally {
        session.close();
    }
}
B. Tiến trình hoàn kho tự động (Release Stock)
@Scheduled(fixedRate = 60000) // Chạy mỗi phút
public void releaseExpiredStock() {
    Session session = sessionFactory.openSession();
    Transaction tx = session.beginTransaction();
    try {
        // Tìm các đơn hàng quá 15 phút
        LocalDateTime limit = LocalDateTime.now().minusMinutes(15);
        List<Order> expiredOrders = session.createQuery(
            "FROM Order WHERE status = 'PENDING' AND createdAt < :limit", Order.class)
            .setParameter("limit", limit)
            .getResultList();

        for (Order order : expiredOrders) {
            Product p = session.get(Product.class, order.getProductId());
            if (p != null) {
                p.setStock(p.getStock() + order.getQuantity()); // Hoàn kho
                session.update(p);
            }
            order.setStatus("EXPIRED"); // Đánh dấu hết hạn
            session.update(order);
        }
        tx.commit();
    } catch (Exception e) {
        if (tx != null) tx.rollback();
    } finally {
        session.close();
    }
}