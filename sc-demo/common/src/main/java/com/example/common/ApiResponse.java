package com.example.common;

/** 统一响应包装，演示跨服务 DTO 共享 */
public record ApiResponse<T>(int code, String message, T data, String servedBy) {
    public static <T> ApiResponse<T> ok(T data, String servedBy) {
        return new ApiResponse<>(200, "OK", data, servedBy);
    }
    public static <T> ApiResponse<T> fail(String message) {
        return new ApiResponse<>(500, message, null, "none");
    }
}
