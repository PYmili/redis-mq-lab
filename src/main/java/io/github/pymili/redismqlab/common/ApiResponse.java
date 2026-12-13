package io.github.pymili.redismqlab.common;

import org.springframework.http.HttpStatus;

/**
 * 统一的 REST API 响应体。
 *
 * @param code    业务状态码，默认与 HTTP 状态码一致
 * @param message 提示信息
 * @param data    响应数据，失败时为 {@code null}
 * @param <T>     响应数据类型
 */
public record ApiResponse<T>(int code, String message, T data) {

    /**
     * 成功响应的默认提示信息。
     */
    private static final String SUCCESS_MESSAGE = "success";

    /**
     * 构造不带数据的成功响应。
     *
     * @return 状态码 200、data 为 {@code null} 的响应
     */
    public static ApiResponse<Void> success() {
        return new ApiResponse<>(HttpStatus.OK.value(), SUCCESS_MESSAGE, null);
    }

    /**
     * 构造携带数据的成功响应。
     *
     * @param <T>  响应数据类型
     * @param data 响应数据
     * @return 状态码 200 的响应
     */
    public static <T> ApiResponse<T> success(T data) {
        return new ApiResponse<>(HttpStatus.OK.value(), SUCCESS_MESSAGE, data);
    }

    /**
     * 构造使用 HTTP 状态码的失败响应。
     *
     * @param status  HTTP 状态
     * @param message 提示信息
     * @return 携带状态码和提示信息的响应，data 为 {@code null}
     */
    public static ApiResponse<Void> error(HttpStatus status, String message) {
        return new ApiResponse<>(status.value(), message, null);
    }

    /**
     * 构造使用自定义业务码的失败响应。
     *
     * @param code    业务状态码
     * @param message 提示信息
     * @return 携带业务码和提示信息的响应，data 为 {@code null}
     */
    public static ApiResponse<Void> error(int code, String message) {
        return new ApiResponse<>(code, message, null);
    }
}
