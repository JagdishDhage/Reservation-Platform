package com.reservationplatform.gateway.web;

import org.springframework.boot.security.autoconfigure.web.servlet.SecurityFilterProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class WebConfig {

    /** After security (user known) and rate limiting (refused requests need no headers). */
    @Bean
    FilterRegistrationBean<ForwardedHeadersFilter> forwardedHeadersFilter() {
        FilterRegistrationBean<ForwardedHeadersFilter> registration = new FilterRegistrationBean<>(new ForwardedHeadersFilter());
        registration.setOrder(SecurityFilterProperties.DEFAULT_FILTER_ORDER + 2);
        return registration;
    }
}
