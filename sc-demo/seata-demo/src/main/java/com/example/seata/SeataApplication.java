package com.example.seata;

import io.seata.spring.annotation.GlobalTransactional;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 分布式事务示例：Seata AT / TCC / SAGA 三种模式对照。
 * 本类用内存状态模拟分支事务，无需真实 DB 即可观察三种模式语义；
 * 生产接入时，@GlobalTransactional 开启全局事务，DataSourceProxy 自动代理 AT 分支。
 */
@SpringBootApplication
@RestController
public class SeataApplication {

    public static void main(String[] args) {
        SpringApplication.run(SeataApplication.class, args);
    }

    private final AtomicInteger orderSeq = new AtomicInteger();
    private final AtomicInteger stockSeq = new AtomicInteger();

    /**
     * AT 模式：对业务代码侵入最低，一个 @GlobalTransactional 覆盖多个分支。
     * 原理：一阶段 undo_log 记录前镜像、本地提交；二阶段 TC 驱动全局提交/回滚，
     *       回滚时按 undo_log 生成反向 SQL 补偿。
     */
    @GetMapping("/at/order")
    @GlobalTransactional(name = "at-create-order", rollbackFor = Exception.class)
    public Map<String, Object> atOrder(@RequestParam(defaultValue = "false") boolean simulateFailure) {
        int orderId = orderSeq.incrementAndGet();
        System.out.println("[AT] 创建订单 orderId=" + orderId);
        System.out.println("[AT] 扣减库存 branch");
        if (simulateFailure) {
            throw new RuntimeException("模拟支付失败 -> 触发全局回滚");
        }
        return Map.of("mode", "AT", "orderId", orderId, "status", "COMMITTED");
    }

    /**
     * TCC 模式：Try-Confirm-Cancel 三阶段，业务侵入高但无全局锁、适合强一致性核心链路。
     * 真实实现需 @TwoPhaseBusinessAction 注解标记 Try 方法并指定 commitMethod/rollbackMethod。
     */
    @GetMapping("/tcc/order")
    public Map<String, Object> tccOrder(@RequestParam(defaultValue = "true") boolean confirm) {
        System.out.println("[TCC] Try: 冻结库存、预留订单");
        if (confirm) {
            System.out.println("[TCC] Confirm: 确认扣减");
            return Map.of("mode", "TCC", "status", "CONFIRMED");
        }
        System.out.println("[TCC] Cancel: 释放预留");
        return Map.of("mode", "TCC", "status", "CANCELLED");
    }

    /**
     * SAGA 模式：长事务正向服务 + 补偿服务，适合跨组织/长流程（如旅行预订）。
     * 与 TCC 区别：SAGA 无 Try 阶段，直接执行正向操作，失败时逐个执行补偿。
     */
    @GetMapping("/saga/order")
    public Map<String, Object> sagaOrder(@RequestParam(defaultValue = "false") boolean failAtStep3) {
        System.out.println("[SAGA] Step1: 创建订单");
        System.out.println("[SAGA] Step2: 扣减库存");
        if (failAtStep3) {
            System.out.println("[SAGA] Step3 失败 -> 开始补偿");
            System.out.println("[SAGA] 补偿: 退还库存");
            System.out.println("[SAGA] 补偿: 取消订单");
            return Map.of("mode", "SAGA", "status", "COMPENSATED");
        }
        System.out.println("[SAGA] Step3: 支付成功");
        return Map.of("mode", "SAGA", "status", "DONE");
    }
}
